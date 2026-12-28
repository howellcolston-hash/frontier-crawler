"""Reading fetched bytes: HTML text and links, JSON decoding, PDF text. Each read runs in a worker process, so a parser
that crashes or hangs on hostile input costs one page, not the run.

Input contract:
    pool = ReaderPool(counts)       # counts["reader_crashes"], counts["reader_timeouts"] are kept up to date
    text, encoding, links, title = await pool.run(HTML_SECONDS, read_html, body, content_type, url)
    pool.close()                    # kills the workers: at the end of a run, and on error
pool.run raises ReaderFailed when the call's worker died twice or ran past the limit; other exceptions from the
reader come back as they were raised. The functions sent must be importable at module level.
read_sitemap reads a sitemap (an index or a URL set, or an RSS or Atom feed, gzipped or not) in a worker too; robots_sitemaps and
newest_first are plain text. read_html reads a feed's item links as its links. Text read from HTML has hidden elements and
invisible characters removed first (drop_hidden, clean_text), so a model that reads it later is not handed hidden instructions;
the stored bytes stay as served.
This module imports only the standard library, trafilatura and lxml (pypdfium2 when a PDF is read), so workers stay small.
"""

from __future__ import annotations

import asyncio
import base64
import codecs
import datetime as dt
import faulthandler
import html as html_module
import io
import multiprocessing
import re
import time
import zipfile
import zlib
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from functools import partial
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple
from urllib.parse import urldefrag, urljoin, urlsplit, urlunsplit

import trafilatura
from trafilatura.utils import detect_encoding

READER_WORKERS = 3              # PROVISIONAL: worker processes reading pages at once
HTML_SECONDS = 60.0             # PROVISIONAL: a worker reading one HTML or JSON body for longer is killed
MARGIN_SECONDS = 30.0           # PROVISIONAL: past a reader's own time limit (PDF text) before its worker is killed
MAX_LINKS_PER_PAGE = 300        # PROVISIONAL: links kept from one page, in page order
MAX_TITLE_CHARS = 300           # PROVISIONAL: a page title is cut to this many characters
MAX_SITEMAP_BYTES = 50_000_000  # PROVISIONAL: a gzipped sitemap is read up to this size unpacked (the sitemap protocol's own limit)
MAX_ARCHIVE_BYTES = 100_000_000  # PROVISIONAL: PDFs in one zip are read up to this size unpacked, together

Links = Tuple[List[Tuple[str, str]], List[str]]

# Files that are never documents. Everything else, including PDFs and spreadsheets, is followed.
_SKIP_EXTENSIONS = (
    ".jpg", ".jpeg", ".png", ".gif", ".svg", ".webp", ".ico", ".bmp", ".css", ".js", ".mjs", ".map",
    ".woff", ".woff2", ".ttf", ".eot", ".mp3", ".mp4", ".avi", ".mov", ".webm", ".wav", ".exe", ".dmg", ".apk",
)
# Share buttons point at a form on a social site, not at a source.
_SHARE_MARKERS = ("/sharer", "/share?", "/intent/tweet", "/shareArticle", "wa.me/?text", "api.whatsapp.com/send?text")
# Legacy charsets as browsers read them: pages labelled with one routinely use its superset's extra characters.
_SUPERSETS = {"gb2312": "gb18030", "gbk": "gb18030", "big5": "big5hkscs", "shift_jis": "cp932", "euc_kr": "cp949"}

# Hidden-content filter, adapted from Scrapling's prompt-injection sanitizer (scrapling/core/shell.py, BSD-3-Clause,
# Copyright (c) 2024 Karim Shoair; licence in licenses/Scrapling-BSD-3-Clause.txt).
_HIDDEN_XPATH = ".//*[@style] | .//*[@aria-hidden='true'] | .//*[@hidden] | .//template"
_HIDING_DECLARATIONS = frozenset({("display", "none"), ("visibility", "hidden")})
_ZERO_HIDING_PROPERTIES = frozenset({"opacity", "font-size", "height", "width", "max-height", "max-width"})
_CSS_NEWLINE = re.compile(r"\r\n?|\f")
# Escapes, strings and unquoted url() first, so a /*, a quote or a ; inside them is never read as CSS.
_STYLE_TOKEN = re.compile(
    r"""(\\.)|"(?:[^"\\\n]|\\.)*"?|'(?:[^'\\\n]|\\.)*'?"""
    r"""|(?<![\w-])url\((?![ \t\n]*["'])(?:[^)\\]|\\.?)*\)?|(/\*.*?(?:\*/|\Z))""",
    re.S | re.I,
)
_ZERO_VALUE = re.compile(r"[+-]?(?:0+(?:\.0+)?|\.0+)(?:e[+-]?[0-9]+)?[a-z%]*")
_IMPORTANT = re.compile(r"![ \t\n]*important$")
_INVISIBLE = re.compile(r"[\u200b\u200c\u200d\ufeff\u2060\u180e\x00-\x08\x0b\x0c\x0e-\x1f]")
_GZIP = b"\x1f\x8b"


class ReaderFailed(Exception):
    """The reader's worker process died, or the read ran past its limit."""


def decode(body: bytes, content_type: str) -> Tuple[str, Optional[str]]:
    """(text, encoding read in). Valid UTF-8 as it is; else the charset the header declares, the one the page's
    <meta> declares, then a detected one. Encoding None: nothing fit, so UTF-8 with replacement characters."""
    try:
        return body.decode("utf-8"), "utf-8"
    except UnicodeDecodeError:
        pass
    header = re.search(r"charset=[\"']?([\w.:-]+)", content_type, re.I)
    meta = re.search(r"<meta[^>]+charset\s*=\s*[\"']?([\w.:-]+)", body[:4096].decode("ascii", "ignore"), re.I)

    def candidates() -> Iterator[str]:
        yield from (found.group(1) for found in (header, meta) if found)
        yield from detect_encoding(body)  # only reached when no declared charset fits

    for name in candidates():
        try:
            codec = codecs.lookup(name).name
            codec = _SUPERSETS.get(codec, codec)
            return body.decode(codec), codec
        except (LookupError, UnicodeDecodeError):
            continue
    return body.decode("utf-8", errors="replace"), None


def _blank_style_token(match: "re.Match[str]") -> str:
    """Keep an escape; a comment becomes a space (so no/**/ne never reads as none), a string or url() an empty string."""
    if match.group(1):
        return match.group(1)
    return " " if match.group(2) else '""'


def is_hidden(element: Any) -> bool:
    """Whether an element is hidden from a page's readers by markup or inline style, declaration by declaration
    (opacity:0.95 and line-height:0.9 stay)."""
    if element.tag == "template" or element.get("aria-hidden") == "true" or element.get("hidden") is not None:
        return True
    style = _STYLE_TOKEN.sub(_blank_style_token, _CSS_NEWLINE.sub("\n", element.get("style") or ""))
    for declaration in style.split(";"):
        prop, _, value = declaration.partition(":")
        prop = prop.strip(" \t\n").lower()
        value = _IMPORTANT.sub("", value.strip(" \t\n").lower()).rstrip(" \t\n")
        if (prop, value) in _HIDING_DECLARATIONS or (prop in _ZERO_HIDING_PROPERTIES and _ZERO_VALUE.fullmatch(value)):
            return True
    return False


def drop_hidden(tree: Any) -> int:
    """Remove the hidden elements of an lxml tree in place; how many were removed."""
    hidden = [element for element in tree.xpath(_HIDDEN_XPATH) if isinstance(element.tag, str) and is_hidden(element)]
    for element in hidden:   # collected first: dropping mid-walk sends the iterator into the detached subtree
        if element.getparent() is not None:
            element.drop_tree()
    return len(hidden)


def clean_text(text: Optional[str]) -> Optional[str]:
    """Text without zero-width and control characters, which can hide instructions from a human reader."""
    return _INVISIBLE.sub("", text) if text else text


def gunzip(body: bytes, limit: int) -> bytes:
    """The bytes unpacked when they are gzipped, up to limit (what is past it is dropped: a gzip bomb stops there)."""
    return zlib.decompressobj(16 + zlib.MAX_WBITS).decompress(body, limit) if body[:2] == _GZIP else body


def normalise(url: str) -> str:
    """Lower-case scheme and host, drop the fragment. Empty when the URL is not http(s) or does not parse.

    A link that is dropped here is not lost: the page it was on is stored, so a better reader can pick it up later.
    """
    try:
        parts = urlsplit(urldefrag(url.strip())[0])
    except ValueError:
        return ""
    if parts.scheme.lower() not in ("http", "https") or not parts.netloc:
        return ""
    return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), parts.path or "/", parts.query, ""))


def extract_links(body: bytes, base_url: str, limit: int = MAX_LINKS_PER_PAGE) -> Links:
    """((url, anchor text) for each distinct link in an HTML page, in page order; links that did not parse, as written)."""
    from lxml import html as lxml_html

    try:
        tree = lxml_html.fromstring(body)
    except Exception:
        return [], []
    own = normalise(base_url)
    found: Dict[str, str] = {}
    unparseable: List[str] = []
    for anchor in tree.iter("a", "area", "link"):
        # A <link> counts only when it names the page's RSS or Atom feed.
        if anchor.tag == "link" and not ("alternate" in (anchor.get("rel") or "").lower()
                                         and any(kind in (anchor.get("type") or "").lower() for kind in ("rss", "atom"))):
            continue
        href = (anchor.get("href") or "").strip()
        if not href:
            continue
        try:
            url = normalise(urljoin(base_url, href))
        except ValueError:
            unparseable.append(href[:500])
            continue
        if not url or url == own or url in found:
            continue
        lowered = url.lower()
        if urlsplit(lowered).path.endswith(_SKIP_EXTENSIONS) or any(marker.lower() in lowered for marker in _SHARE_MARKERS):
            continue
        found[url] = " ".join((anchor.text_content() or anchor.get("title") or anchor.get("alt") or "").split())[:200]
        if len(found) >= limit:
            break
    return list(found.items()), unparseable


def looks_like_html(content_type: Optional[str], body: bytes) -> bool:
    content_type = (content_type or "").lower()
    if "html" in content_type:
        return True
    return not content_type and body.lstrip()[:1] == b"<"


def title_of(raw: Any) -> Optional[str]:
    """A title with its whitespace collapsed, cut to MAX_TITLE_CHARS; None when empty."""
    return " ".join(str(raw or "").split())[:MAX_TITLE_CHARS] or None


def read_html(body: bytes, content_type: str, url: str) -> Tuple[Optional[str], Optional[str], Optional[Links], Optional[str]]:
    """(markdown text, encoding read in, the page's links, its <title>). An RSS or Atom feed gives its item links and title;
    links and title are None for other bytes that do not look like HTML."""
    html, encoding = decode(body, content_type)
    try:
        from trafilatura.utils import load_html

        tree = load_html(html)
        if tree is not None:
            drop_hidden(tree)
        text = clean_text(trafilatura.extract(tree, output_format="markdown", include_comments=False, include_tables=True)) if tree is not None else None
    except Exception:  # a page trafilatura cannot read is stored without text
        text = None
    if not looks_like_html(content_type, body):
        feed = read_feed(body)
        if feed is None:
            return text, encoding, None, None
        return text, encoding, ([(link, "") for link, _ in feed[1]][:MAX_LINKS_PER_PAGE], []), feed[0]
    # From the decoded text, so a page in a legacy encoding gets its title in it.
    found = re.search(r"<title(?:\s[^>]*)?>(.*?)</title\s*>", html, re.I | re.S)
    return text, encoding, extract_links(body, url), title_of(html_module.unescape(found.group(1))) if found else None


def robots_sitemaps(body: bytes) -> List[str]:
    """The sitemaps a robots.txt names, in order, normalised. Plain line splitting: nothing here parses markup."""
    found: List[str] = []
    for line in body.decode("utf-8-sig", errors="replace").splitlines():   # -sig: a byte-order mark would hide the first line
        name, _, value = line.partition(":")
        url = normalise(value) if name.strip().lower() == "sitemap" else ""
        if url and url not in found:
            found.append(url)
    return found


def _xml_root(body: bytes) -> Any:
    """The root element of XML bytes, gzipped or not, or None."""
    from lxml import etree

    # No entities, no network, no huge trees; recover reads what it can of a cut or sloppy file.
    try:
        root = etree.fromstring(gunzip(body, MAX_SITEMAP_BYTES), etree.XMLParser(recover=True, resolve_entities=False, no_network=True))
    except Exception:
        return None
    return root if root is not None and isinstance(root.tag, str) else None


def read_feed(body: bytes) -> Optional[Tuple[Optional[str], List[Tuple[str, str]]]]:
    """(title, [(normalised item link, its date or "")]) of an RSS or Atom feed, gzipped or not; None for anything else.
    Elements are matched by local name, so namespaced feeds read the same."""
    from lxml import etree

    try:
        head = gunzip(body[:4096], 4096).lstrip()[:200].lower()
    except zlib.error:
        return None
    if not (head.startswith(b"<?xml") or head.startswith(b"<rss") or head.startswith(b"<feed") or head.startswith(b"<rdf")):
        return None
    root = _xml_root(body)
    if root is None or etree.QName(root).localname.lower() not in ("rss", "feed", "rdf"):
        return None
    name = lambda element: etree.QName(element).localname.lower() if isinstance(element.tag, str) else ""  # noqa: E731
    title = None
    entries: List[Tuple[str, str]] = []
    for element in root.iter():
        kind = name(element)
        if kind == "title" and title is None:
            title = title_of(element.text)
        if kind not in ("item", "entry"):
            continue
        fields = {name(field): field for field in element if name(field) != "link"}
        # Atom may list several links: the entry's own page is the one with no rel or rel="alternate".
        link = next((field for field in element if name(field) == "link" and field.get("rel", "alternate") == "alternate"), None)
        href = ((link.get("href") or link.text or "") if link is not None else "").strip()
        when = next(((fields[key].text or "").strip() for key in ("updated", "published", "pubdate", "date") if key in fields), "")
        url = normalise(href)
        if url:
            entries.append((url, when))
    return title, entries


def read_sitemap(body: bytes) -> Tuple[str, List[Tuple[str, str]]]:
    """("index" or "urlset", [(normalised loc, lastmod or "")]) of a sitemap, gzipped or not, with its alternate-language
    links (xhtml:link rel="alternate"). An RSS or Atom feed, which the sitemap protocol accepts, reads as a urlset.
    Raises ValueError for anything else."""
    from lxml import etree

    feed = read_feed(body)
    if feed is not None:
        return "urlset", feed[1]
    root = _xml_root(body)
    kind = etree.QName(root).localname if root is not None else ""
    if kind not in ("sitemapindex", "urlset"):
        raise ValueError("not a sitemap")
    item_name = "sitemap" if kind == "sitemapindex" else "url"
    entries = []
    for item in root:
        if isinstance(item.tag, str) and etree.QName(item).localname == item_name:
            fields = {etree.QName(field).localname: (field.text or "").strip() for field in item if isinstance(field.tag, str)}
            url = normalise(fields.get("loc", ""))
            if url:
                entries.append((url, fields.get("lastmod", "")))
            for field in item:   # the same page in other languages
                if isinstance(field.tag, str) and etree.QName(field).localname == "link" and field.get("rel") == "alternate":
                    alternate = normalise(field.get("href") or "")
                    if alternate and alternate != url:
                        entries.append((alternate, fields.get("lastmod", "")))
    return ("index" if kind == "sitemapindex" else "urlset"), entries


def newest_first(entries: List[Tuple[str, str]]) -> List[Tuple[str, str]]:
    """(url, lastmod) entries with a lastmod newest first, then those without one (or with one that does not parse), in their order."""
    def key(entry: Tuple[str, str]) -> Tuple[int, float]:
        try:
            when = dt.datetime.fromisoformat(entry[1].replace("Z", "+00:00"))
        except ValueError:
            return 1, 0.0
        return 0, -(when if when.tzinfo else when.replace(tzinfo=dt.timezone.utc)).timestamp()

    return sorted(entries, key=key)


SCANNED_PAGE_CHARS = 20    # PROVISIONAL: a page with fewer characters of text counts as having none
SCANNED_PAGE_SHARE = 0.2   # PROVISIONAL: above this share of such pages, the file is noted as partly a scan


def pdf_text(body: bytes, seconds: float) -> Tuple[str, Optional[str], Optional[str]]:
    """(text of every page, a note, the title in its metadata). Scanned pages have no text. The note says when `seconds`
    ran out first, or when more than SCANNED_PAGE_SHARE of the pages gave no text: such a file is partly a scan, its
    text is incomplete, and the pipeline keeps its bytes."""
    import pypdfium2

    pdf = pypdfium2.PdfDocument(body)
    try:
        title = title_of(pdf.get_metadata_dict().get("Title"))
        parts = []
        deadline = time.monotonic() + seconds
        for index in range(len(pdf)):
            if time.monotonic() > deadline:
                return "\n".join(parts), f"text read for the first {index} of {len(pdf)} pages", title
            page = pdf[index]
            textpage = page.get_textpage()
            parts.append(textpage.get_text_bounded())
            textpage.close()
            page.close()
        empty = sum(1 for part in parts if len(part.strip()) < SCANNED_PAGE_CHARS)
        note = f"no text on {empty} of {len(parts)} pages" if empty > SCANNED_PAGE_SHARE * len(parts) else None
        return "\n".join(parts), note, title
    finally:
        pdf.close()


_SIGNED_DOC = re.compile(rb"<(?:\w+:)?SignedDoc\b")
_CONTAINERS = (".ddoc", ".bdoc", ".asice", ".sce", ".asics", ".zip")
# possessive, and no "<" inside a tag (XML allows none): a hostile page of unclosed tags is passed over in one go
_DATA_FILE = re.compile(rb"""<(?:\w+:)?DataFile\b((?:[^<>"']++|"[^"<]*+"|'[^'<]*+')*+)>([^<]*)""")
_FILE_NAME = re.compile(rb"""\bFilename=(?:"([^"]*)"|'([^']*)')""")


def is_archive(body: bytes) -> bool:
    """A zip by its first bytes (also Office files and signed containers, whatever type the server gives them), or an
    older signed container (DDOC): XML that holds its files as Base64."""
    return body[:4] == b"PK\x03\x04" or bool(_SIGNED_DOC.search(body[:1000]))


def _unzip(archive: zipfile.ZipFile, info: zipfile.ZipInfo, most: int) -> bytes:
    with archive.open(info) as member:
        return member.read(most)   # what it really unpacks to, not the size it declares: a bomb stops here


def _listing(body: bytes) -> List[Tuple[str, Callable[[int], bytes]]]:
    """(name, a function that reads at most so many bytes) of each file inside a zip or signed container."""
    if body[:2] == b"PK":
        archive = zipfile.ZipFile(io.BytesIO(body))
        return [(i.filename, partial(_unzip, archive, i)) for i in archive.infolist()
                if not i.is_dir() and not i.filename.startswith("META-INF/") and i.filename != "mimetype"]
    files = []
    for attributes, content in _DATA_FILE.findall(body):
        name = _FILE_NAME.search(attributes)
        files.append(((name[1] or name[2] or b"").decode("utf-8", "replace") if name else "", lambda most, content=content: base64.b64decode(content)[:most]))
    return files


def _members(body: bytes) -> List[Tuple[str, Callable[[int], bytes]]]:
    """_listing, with a container inside the container (a signed one is often signed again) replaced by its own files."""
    out, room = [], MAX_ARCHIVE_BYTES   # what the inner containers may hold together
    for name, read in _listing(body):
        inner = []
        if name.lower().endswith(_CONTAINERS):
            try:
                data = read(room + 1)
                room -= min(len(data), room)
                inner = _listing(data) if room and is_archive(data) else []
            except Exception:   # damaged: it stays in the list as one file that is not a PDF
                pass
        out += inner or [(name, read)]
    return out


def archive_text(body: bytes, seconds: float) -> Tuple[Optional[str], Optional[str], Optional[str]]:
    """(text of the PDFs in a zip or signed container, a note, the first title). The note says what was not read; the
    pipeline keeps the bytes of every archive. Raises ValueError when it holds no PDF."""
    inside = _members(body)
    pdfs = [read for name, read in inside if name.lower().endswith(".pdf")]
    if not pdfs:
        raise ValueError(f"no PDF among its {len(inside)} files")
    parts, notes, unread, title, room, deadline = [], [], [], None, MAX_ARCHIVE_BYTES, time.monotonic() + seconds
    if len(inside) > len(pdfs):
        notes.append(f"{len(inside) - len(pdfs)} files other than PDFs not read")
    for number, read in enumerate(pdfs):
        try:   # one damaged or encrypted PDF does not lose the others
            data = read(room + 1)
            room -= len(data)
            if room < 0 or time.monotonic() > deadline:
                notes.append(f"read the first {number} of {len(pdfs)} PDFs")
                break
            text, note, own = pdf_text(data, deadline - time.monotonic())
        except Exception as exc:
            text, note, own = "", f"not read: {exc}", None
        parts.append(text)
        title = title or own
        if note:
            unread.append(f"PDF {number + 1} {note}")
    notes += unread[:3] + ([f"and {len(unread) - 3} more PDFs"] if len(unread) > 3 else [])
    return "\n".join(parts), "; ".join(notes) or None, title


def _context() -> Any:
    # forkserver, not fork: the crawler has threads and an event loop, which a forked child would inherit half-copied.
    # Workers fork from a single-threaded server that has imported only this module, so a new or replaced pool starts fast.
    context = multiprocessing.get_context("forkserver")
    context.set_forkserver_preload([__name__])
    return context


class ReaderPool:
    """Worker processes for reading. A call that finds its pool broken (its worker died, or another call's did) is
    tried once more alone, in a spare one-worker pool, so a page that crashes its reader again takes no other page with it."""

    def __init__(self, counts: Dict[str, Any], workers: int = READER_WORKERS) -> None:
        self._counts = counts
        counts.setdefault("reader_crashes", 0)
        counts.setdefault("reader_timeouts", 0)
        self._workers = {"main": workers, "spare": 1}
        self._pools: Dict[str, Optional[ProcessPoolExecutor]] = {"main": None, "spare": None}
        self._slots = asyncio.Semaphore(workers)  # each call sent finds a free worker, so its limit counts reading, not queueing
        self._retry = asyncio.Lock()

    async def run(self, limit: float, fn: Callable[..., Any], *args: Any) -> Any:
        async with self._slots:
            try:
                return await self._call("main", limit, fn, args)
            except BrokenProcessPool:
                pass
        async with self._retry:
            try:
                return await self._call("spare", limit, fn, args)
            except BrokenProcessPool:
                self._counts["reader_crashes"] += 1
                raise ReaderFailed("reader crashed") from None

    async def _call(self, name: str, limit: float, fn: Callable[..., Any], args: Tuple[Any, ...]) -> Any:
        pool = self._pools[name]
        if pool is None:
            # faulthandler: a worker that crashes prints the Python stack it crashed in (file, line, function; no arguments).
            pool = self._pools[name] = ProcessPoolExecutor(self._workers[name], mp_context=_context(), initializer=faulthandler.enable)
        try:
            return await asyncio.wait_for(asyncio.wrap_future(pool.submit(fn, *args)), limit)
        except BrokenProcessPool:
            self._drop(name, pool)
            raise
        except TimeoutError:
            self._counts["reader_timeouts"] += 1
            self._drop(name, pool)  # the only way to stop a hung reader; calls on its other workers are retried
            raise ReaderFailed("reader timed out") from None

    def _drop(self, name: str, pool: ProcessPoolExecutor) -> None:
        if self._pools[name] is pool:
            self._pools[name] = None
        # shortcut: _processes is private; Python 3.14 has ProcessPoolExecutor.kill_workers()
        for process in list((pool._processes or {}).values()):
            if process.is_alive():
                process.kill()
        pool.shutdown(wait=False, cancel_futures=True)

    def close(self) -> None:
        for name, pool in list(self._pools.items()):
            if pool is not None:
                self._drop(name, pool)

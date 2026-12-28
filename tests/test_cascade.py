"""Checks for the fetcher: which tier answers, what is kept, and what is refused. No live network."""

from __future__ import annotations

import asyncio
import base64
import io
import time
import zipfile
from typing import Any, Dict, List, Optional

import httpx
import pytest

from frontier_crawler.harvester import cascade as cascade_module
from frontier_crawler.harvester import readers
from frontier_crawler.harvester.cascade import BlockedAddress, HarvesterCascade, ScrapeResult, check_public, is_tracker

REAL_CURL_GET = HarvesterCascade._curl_get   # conftest swaps it for an offline stand-in during each test

WORDS = "The port authority published the berth schedule and the tariff for bulk cargo. " * 15
# Three pages, one line of text each, made with reportlab.
PDF = base64.b64decode("JVBERi0xLjMKJZOMi54gUmVwb3J0TGFiIEdlbmVyYXRlZCBQREYgZG9jdW1lbnQgKG9wZW5zb3VyY2UpCjEgMCBvYmoKPDwKL0YxIDIgMCBSCj4+CmVuZG9iagoyIDAgb2JqCjw8Ci9CYXNlRm9udCAvSGVsdmV0aWNhIC9FbmNvZGluZyAvV2luQW5zaUVuY29kaW5nIC9OYW1lIC9GMSAvU3VidHlwZSAvVHlwZTEgL1R5cGUgL0ZvbnQKPj4KZW5kb2JqCjMgMCBvYmoKPDwKL0NvbnRlbnRzIDkgMCBSIC9NZWRpYUJveCBbIDAgMCA1OTUuMjc1NiA4NDEuODg5OCBdIC9QYXJlbnQgOCAwIFIgL1Jlc291cmNlcyA8PAovRm9udCAxIDAgUiAvUHJvY1NldCBbIC9QREYgL1RleHQgL0ltYWdlQiAvSW1hZ2VDIC9JbWFnZUkgXQo+PiAvUm90YXRlIDAgL1RyYW5zIDw8Cgo+PiAKICAvVHlwZSAvUGFnZQo+PgplbmRvYmoKNCAwIG9iago8PAovQ29udGVudHMgMTAgMCBSIC9NZWRpYUJveCBbIDAgMCA1OTUuMjc1NiA4NDEuODg5OCBdIC9QYXJlbnQgOCAwIFIgL1Jlc291cmNlcyA8PAovRm9udCAxIDAgUiAvUHJvY1NldCBbIC9QREYgL1RleHQgL0ltYWdlQiAvSW1hZ2VDIC9JbWFnZUkgXQo+PiAvUm90YXRlIDAgL1RyYW5zIDw8Cgo+PiAKICAvVHlwZSAvUGFnZQo+PgplbmRvYmoKNSAwIG9iago8PAovQ29udGVudHMgMTEgMCBSIC9NZWRpYUJveCBbIDAgMCA1OTUuMjc1NiA4NDEuODg5OCBdIC9QYXJlbnQgOCAwIFIgL1Jlc291cmNlcyA8PAovRm9udCAxIDAgUiAvUHJvY1NldCBbIC9QREYgL1RleHQgL0ltYWdlQiAvSW1hZ2VDIC9JbWFnZUkgXQo+PiAvUm90YXRlIDAgL1RyYW5zIDw8Cgo+PiAKICAvVHlwZSAvUGFnZQo+PgplbmRvYmoKNiAwIG9iago8PAovUGFnZU1vZGUgL1VzZU5vbmUgL1BhZ2VzIDggMCBSIC9UeXBlIC9DYXRhbG9nCj4+CmVuZG9iago3IDAgb2JqCjw8Ci9BdXRob3IgKGFub255bW91cykgL0NyZWF0aW9uRGF0ZSAoRDoyMDI2MTEwOTIxMDYxNy0wNScwMCcpIC9DcmVhdG9yIChhbm9ueW1vdXMpIC9LZXl3b3JkcyAoKSAvTW9kRGF0ZSAoRDoyMDI2MTEwOTIxMDYxNy0wNScwMCcpIC9Qcm9kdWNlciAoUmVwb3J0TGFiIFBERiBMaWJyYXJ5IC0gXChvcGVuc291cmNlXCkpIAogIC9TdWJqZWN0ICh1bnNwZWNpZmllZCkgL1RpdGxlICh1bnRpdGxlZCkgL1RyYXBwZWQgL0ZhbHNlCj4+CmVuZG9iago4IDAgb2JqCjw8Ci9Db3VudCAzIC9LaWRzIFsgMyAwIFIgNCAwIFIgNSAwIFIgXSAvVHlwZSAvUGFnZXMKPj4KZW5kb2JqCjkgMCBvYmoKPDwKL0ZpbHRlciBbIC9BU0NJSTg1RGVjb2RlIC9GbGF0ZURlY29kZSBdIC9MZW5ndGggMTQ2Cj4+CnN0cmVhbQpHYXBBMDBhW3Q6JjQiV2w6W3EpYz0+Uy47SyZxbUQ9TyUoOioxKUpMTG5yR0lNZGw6WWB0bmRYcSkmblNRMGhHMSFQS1tlNUdEZCNnPEtJYV9ERXFVIUExQkpuU1BCRz88Xi9vZk1TcWU/YiM5MFNyRGJLXiJKKj9nIjVlTnJaXnVNb1MuN3Q+SWtAJlIzRE1+PmVuZHN0cmVhbQplbmRvYmoKMTAgMCBvYmoKPDwKL0ZpbHRlciBbIC9BU0NJSTg1RGVjb2RlIC9GbGF0ZURlY29kZSBdIC9MZW5ndGggMTQ2Cj4+CnN0cmVhbQpHYXBBMDBhW3Q6JjQiV2w6W3EpYz0+Uy47SyZxbUQ9TyUoOioxKUpMTG5yR0lNZGw6WWB0bmRYcSkmblNRMGhHMSFQS1tlNUdEZCNnPEtJYV9ERXFVIUExQkpuU1BCRz88XjBabG1VUG4wQUxWKDpXRHNhaFghUzBsdF5sN0lqK2IvXXFMcWFRTDRrNGdgY1t+PmVuZHN0cmVhbQplbmRvYmoKMTEgMCBvYmoKPDwKL0ZpbHRlciBbIC9BU0NJSTg1RGVjb2RlIC9GbGF0ZURlY29kZSBdIC9MZW5ndGggMTQ2Cj4+CnN0cmVhbQpHYXBBMDBhW3Q6JjQiV2w6W3EpYz0+T0FvXy9fdF0vRVsoLSoxKUpMTG5yR0lNZGw6WWB0bmRYcSkmblNQak0+MExnSDQ7KzQpZUttM19jVkA+cC4iVFM6cDFJVHBUQmY5VlU0R0VoSUkoW2E7Ty1ZJUdJaFghUzBsdF5tanJaXyZPb1MuN3Q+SWtAJyshTF5+PmVuZHN0cmVhbQplbmRvYmoKeHJlZgowIDEyCjAwMDAwMDAwMDAgNjU1MzUgZiAKMDAwMDAwMDA2MSAwMDAwMCBuIAowMDAwMDAwMDkyIDAwMDAwIG4gCjAwMDAwMDAxOTkgMDAwMDAgbiAKMDAwMDAwMDQwMiAwMDAwMCBuIAowMDAwMDAwNjA2IDAwMDAwIG4gCjAwMDAwMDA4MTAgMDAwMDAgbiAKMDAwMDAwMDg3OCAwMDAwMCBuIAowMDAwMDAxMTM5IDAwMDAwIG4gCjAwMDAwMDEyMTAgMDAwMDAgbiAKMDAwMDAwMTQ0NiAwMDAwMCBuIAowMDAwMDAxNjgzIDAwMDAwIG4gCnRyYWlsZXIKPDwKL0lEIApbPDkxMjc5NDkxYjgzNzJhZGRmZjc4NGJiMmZlZmFlMTMwPjw5MTI3OTQ5MWI4MzcyYWRkZmY3ODRiYjJmZWZhZTEzMD5dCiUgUmVwb3J0TGFiIGdlbmVyYXRlZCBQREYgZG9jdW1lbnQgLS0gZGlnZXN0IChvcGVuc291cmNlKQoKL0luZm8gNyAwIFIKL1Jvb3QgNiAwIFIKL1NpemUgMTIKPj4Kc3RhcnR4cmVmCjE5MjAKJSVFT0YK")


def _fetch(handler: Any, url: str = "https://a.test/x", browser: Optional[List[str]] = None, monkeypatch: Any = None,
           reader: Any = None) -> ScrapeResult:
    """Fetch through a fake server. When `browser` is a list, the browser tier is replaced and records its calls.
    reader replaces the HTML reader (a module-level function: it runs in a worker process)."""

    async def run() -> ScrapeResult:
        async with HarvesterCascade(client=httpx.AsyncClient(transport=httpx.MockTransport(handler))) as fetcher:
            if browser is not None:
                async def fake_browser(url: str, prior_note: Optional[str], prior_status: int, *_: Any) -> ScrapeResult:
                    browser.append(url)
                    return ScrapeResult(url, 0, b"", None, 0, "HEADLESS_PLAYWRIGHT", "browser got nothing")

                monkeypatch.setattr(fetcher, "_browser", fake_browser)
            if reader is not None:
                fetcher.read_html = reader
            return await fetcher.fetch(url)

    return asyncio.run(run())


def _html(body: str, status: int = 200) -> Any:
    return lambda request: httpx.Response(status, text=f"<html><body>{body}</body></html>", headers={"content-type": "text/html"})


def test_json_is_the_api_tier() -> None:
    result = _fetch(lambda request: httpx.Response(200, json={"rate": 12.0}))
    assert result.tier_used == "API" and result.raw_payload == b'{"rate":12.0}' and result.error_message is None


def test_a_page_of_text_needs_no_browser(monkeypatch: pytest.MonkeyPatch) -> None:
    browser: List[str] = []
    result = _fetch(lambda request: httpx.Response(200, text=f"<html><head><title>Berths</title></head><body><p>{WORDS}</p></body></html>",
                                                   headers={"content-type": "text/html"}), browser=browser, monkeypatch=monkeypatch)
    assert result.tier_used == "DOM_TRAFILATURA" and result.word_count >= 150 and not browser and result.title == "Berths"


def test_an_index_page_of_links_needs_no_browser(monkeypatch: pytest.MonkeyPatch) -> None:
    browser: List[str] = []
    links = "".join(f'<a href="/notice/{i}">Notice {i}</a> ' for i in range(12))
    result = _fetch(_html(links), browser=browser, monkeypatch=monkeypatch)
    assert result.word_count < 150 and b"/notice/11" in result.raw_payload and not browser


def test_an_empty_shell_goes_to_the_browser_and_its_bytes_are_kept_if_that_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    browser: List[str] = []
    result = _fetch(_html('<div id="app"></div>'), browser=browser, monkeypatch=monkeypatch)
    assert browser == ["https://a.test/x"]
    assert b'id="app"' in result.raw_payload and result.error_message == "browser got nothing"


# One sentence per language, in a legacy encoding its pages are often served in.
LEGACY = {
    "gb18030": "港口管理局公布了泊位时间表和散装货物的关税。今年第三季度的进出口贸易总额比去年同期增长了百分之十二。",
    "big5": "港務局公布了泊位時間表和散裝貨物的關稅。今年第三季度的進出口貿易總額比去年同期增長了百分之十二。",
    "shift_jis": "港湾局は岸壁の時刻表とばら積み貨物の料金を公表しました。今年の第三四半期の輸出入総額は前年同期比で十二パーセント増加しました。",
    "euc-kr": "항만청은 선석 일정과 벌크 화물 관세를 발표했습니다. 올해 3분기 수출입 총액은 작년 같은 기간보다 12퍼센트 증가했습니다.",
    "windows-1251": "Портовое управление опубликовало расписание причалов и тариф на навалочные грузы.",
    "windows-1256": "نشرت هيئة الميناء جدول الأرصفة والتعريفة الخاصة بالبضائع السائبة.",
}


def _legacy_fetch(encoding: str, header: str, meta: str = "") -> tuple:
    sentence = LEGACY[encoding]
    body = f"<html><head>{meta}<title>t</title></head><body><article><p>{sentence}</p><p>{sentence}</p></article></body></html>".encode(encoding)

    async def run() -> tuple:
        server = lambda request: httpx.Response(200, content=body, headers={"content-type": header})
        fetcher = HarvesterCascade(client=httpx.AsyncClient(transport=httpx.MockTransport(server)))
        return await fetcher._http("https://a.test/x", httpx.Timeout(5), {}), fetcher.counts["decoded_non_utf8"]

    (result, _), counted = asyncio.run(run())
    return result, body, sentence, counted


@pytest.mark.parametrize("encoding", sorted(LEGACY))
@pytest.mark.parametrize("declared", ["header", "meta", "http-equiv", "nowhere"])
def test_a_page_in_a_legacy_encoding_is_read_in_it(encoding: str, declared: str) -> None:
    header = f"text/html; charset={encoding}" if declared == "header" else "text/html"
    meta = {"meta": f'<meta charset="{encoding}">',
            "http-equiv": f'<meta http-equiv="Content-Type" content="text/html; charset={encoding}">'}.get(declared, "")
    result, body, sentence, counted = _legacy_fetch(encoding, header, meta)
    assert sentence[:12] in result.markdown_content and "\ufffd" not in result.markdown_content
    assert result.raw_payload == body and result.word_count >= 1 and counted == 1


def test_a_bogus_or_wrong_declared_charset_falls_back_to_detection() -> None:
    for header in ("text/html; charset=no-such-charset", "text/html; charset=shift_jis"):
        result, body, sentence, _ = _legacy_fetch("gb18030", header)
        assert sentence[:12] in result.markdown_content and result.raw_payload == body


def _no_encoding_fits(body: bytes, content_type: str, url: str) -> Any:
    """read_html as it answers when no encoding fits. Module level, so a worker process can import it."""
    text, _, links, title = readers.read_html(body, content_type, url)
    return text, None, links, title


def test_bytes_no_encoding_fits_are_read_as_utf8_with_a_note(monkeypatch: pytest.MonkeyPatch) -> None:
    body = b"<html><body><p>" + b"word \xff " * 200 + b"</p></body></html>"
    monkeypatch.setattr(readers, "detect_encoding", lambda body: ["no-such-charset"])
    text, encoding = readers.decode(body, "text/html; charset=bogus")
    assert encoding is None and "\ufffd" in text
    result = _fetch(lambda request: httpx.Response(200, content=body, headers={"content-type": "text/html; charset=bogus"}), reader=_no_encoding_fits)
    assert result.word_count >= 150 and result.raw_payload == body and result.error_message == "text encoding not detected"


def test_a_utf8_page_is_unchanged_whatever_it_declares() -> None:
    text = "Портовое управление 港口管理局 " * 80
    body = f"<html><body><p>{text}</p></body></html>".encode("utf-8")
    result = _fetch(lambda request: httpx.Response(200, content=body, headers={"content-type": "text/html; charset=windows-1251"}))
    assert "Портовое управление 港口管理局" in result.markdown_content and result.raw_payload == body and result.error_message is None


def test_json_honours_its_declared_charset() -> None:
    body = '{"name": "Портовое управление"}'.encode("windows-1251")
    result = _fetch(lambda request: httpx.Response(200, content=body, headers={"content-type": "application/json; charset=windows-1251"}))
    assert result.tier_used == "API" and "Портовое управление" in result.markdown_content and result.raw_payload == body


def test_a_dead_link_does_not_launch_a_browser_but_a_refusal_does(monkeypatch: pytest.MonkeyPatch) -> None:
    browser: List[str] = []
    gone = _fetch(_html("Not found", 404), browser=browser, monkeypatch=monkeypatch)
    assert gone.http_status == 404 and not browser
    refused = _fetch(_html("Forbidden", 403), browser=browser, monkeypatch=monkeypatch)
    assert len(browser) == 1 and refused.http_status == 403 and b"Forbidden" in refused.raw_payload


def _curl_serves(monkeypatch: pytest.MonkeyPatch, status: int, body: bytes, final_url: str = "") -> List[str]:
    """The fingerprint tier answers with status and body; returns the URLs it was asked for."""
    asked: List[str] = []

    async def served(self: Any, url: str, limits: Any) -> Any:
        asked.append(url)
        return status, {"content-type": "text/html"}, final_url or url, body

    monkeypatch.setattr(HarvesterCascade, "_curl_get", served)
    return asked


def test_a_refusal_is_asked_again_with_a_browsers_fingerprint_before_the_browser(monkeypatch: pytest.MonkeyPatch) -> None:
    asked = _curl_serves(monkeypatch, 200, f"<html><body><p>{WORDS}</p></body></html>".encode())
    browser: List[str] = []
    result = _fetch(_html("Forbidden", 403), browser=browser, monkeypatch=monkeypatch)
    assert asked == ["https://a.test/x"] and not browser
    assert result.tier_used == "HTTP_IMPERSONATE" and result.http_status == 200 and result.word_count >= 150


def test_a_fingerprint_also_refused_goes_on_to_the_browser_and_a_dead_link_is_not_asked_again(monkeypatch: pytest.MonkeyPatch) -> None:
    asked = _curl_serves(monkeypatch, 403, b"<html><body>Forbidden</body></html>")
    browser: List[str] = []
    _fetch(_html("Not found", 404), browser=browser, monkeypatch=monkeypatch)
    assert not asked and not browser
    result = _fetch(_html("Forbidden", 403), browser=browser, monkeypatch=monkeypatch)
    assert asked and browser == ["https://a.test/x"] and result.http_status == 403


def test_a_server_that_hangs_up_on_httpx_is_asked_with_a_fingerprint(monkeypatch: pytest.MonkeyPatch) -> None:
    _curl_serves(monkeypatch, 200, f"<html><body><p>{WORDS}</p></body></html>".encode())

    def hangs_up(request: httpx.Request) -> httpx.Response:
        raise httpx.RemoteProtocolError("Server disconnected without sending a response.", request=request)

    assert _fetch(hangs_up).tier_used == "HTTP_IMPERSONATE"


def test_the_fingerprint_tier_refuses_a_private_final_address(monkeypatch: pytest.MonkeyPatch) -> None:
    _curl_serves(monkeypatch, 200, b"<html>x</html>", final_url="http://169.254.169.254/latest")
    with pytest.raises(BlockedAddress):
        _fetch(_html("Forbidden", 403))


def test_curl_refuses_a_redirect_to_a_private_address_and_a_file_over_the_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pins curl_cffi's own guards, which the fingerprint tier relies on. A local server only: nothing leaves the machine."""
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/away":
                self.send_response(302)
                self.send_header("Location", f"http://127.0.0.1:{self.server.server_port}/ok")
                self.end_headers()
                return
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"x" * (5000 if self.path == "/big" else 10))

        def log_message(self, *args: Any) -> None:
            pass

    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(HarvesterCascade, "_curl_get", REAL_CURL_GET)
    monkeypatch.setattr(cascade_module, "MAX_BYTES", 1000)
    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_port}"

    async def run() -> List[Any]:
        async with HarvesterCascade() as fetcher:
            outcomes = []
            for path in ("/ok", "/away", "/big"):
                try:
                    outcomes.append((await fetcher._curl_get(base + path, (10.0, 5.0)))[0])
                except Exception as exc:
                    outcomes.append(str(exc))
            return outcomes

    try:
        ok, away, big = asyncio.run(run())
    finally:
        server.shutdown()
    assert ok == 200 and "internal IP" in away and "maximum allowed file size" in big


def test_a_dead_host_is_a_failed_result_not_an_exception(monkeypatch: pytest.MonkeyPatch) -> None:
    browser: List[str] = []

    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("no route", request=request)

    result = _fetch(down, browser=browser, monkeypatch=monkeypatch)
    assert result.raw_payload == b"" and "ConnectError" in result.error_message and not browser


def test_a_file_over_the_cap_is_recorded_and_not_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cascade_module, "MAX_BYTES", 1000)
    declared = _fetch(lambda request: httpx.Response(200, content=b"x" * 5000, headers={"content-type": "text/csv"}))
    assert declared.too_large_bytes == 5000 and declared.raw_payload == b"" and declared.content_type == "text/csv"

    async def body() -> Any:
        for _ in range(50):
            yield b"x" * 100

    streamed = _fetch(lambda request: httpx.Response(200, content=body()))   # no declared length
    assert streamed.raw_payload == b"" and 1000 < streamed.too_large_bytes <= 1100 and streamed.error_message == "too large"


def test_pdf_text_is_read_from_every_page() -> None:
    result = _fetch(lambda request: httpx.Response(200, content=PDF, headers={"content-type": "application/pdf"}), url="https://a.test/gazette.pdf")
    assert result.tier_used == "PDF" and result.raw_payload == PDF and result.error_message is None
    assert "Gazette notice 0" in result.markdown_content and "Company 2" in result.markdown_content
    assert result.title == "untitled"   # the metadata title reportlab wrote


def test_pdf_reading_stops_at_the_time_limit_and_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cascade_module, "PDF_SECONDS", -1.0)
    result = _fetch(lambda request: httpx.Response(200, content=PDF, headers={"content-type": "application/pdf"}))
    assert result.raw_payload == PDF and result.error_message == "text read for the first 0 of 3 pages"


def test_a_damaged_pdf_is_still_stored() -> None:
    result = _fetch(lambda request: httpx.Response(200, content=b"%PDF-1.4 broken", headers={"content-type": "application/pdf"}))
    assert result.raw_payload == b"%PDF-1.4 broken" and result.error_message.startswith("pdf not read")


def _zip(files: Dict[str, bytes]) -> bytes:
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for name, data in files.items():
            z.writestr(name, data)
    return out.getvalue()


def test_a_signed_container_gives_the_text_of_its_pdfs() -> None:
    body = _zip({"mimetype": b"application/vnd.etsi.asic-e+zip", "META-INF/signatures1.xml": b"<x/>", "report.pdf": PDF})
    result = _fetch(lambda request: httpx.Response(200, content=body, headers={"content-type": "application/binary"}))
    assert result.tier_used == "ARCHIVE" and result.raw_payload == body and result.error_message is None
    assert "Gazette notice 0" in result.markdown_content and "META-INF" not in result.markdown_content


def test_what_an_archive_holds_besides_readable_pdfs_is_noted(monkeypatch: pytest.MonkeyPatch) -> None:
    text, note, _ = readers.archive_text(_zip({"a.pdf": PDF, "b.pdf": b"broken", "c.docx": b"x"}), 60)
    assert "Company 2" in text and note.startswith("1 files other than PDFs not read; PDF 2 not read")
    many = readers.archive_text(_zip({"a.pdf": PDF, **{f"{i}.pdf": b"x" for i in range(9)}}), 60)
    assert "Company 2" in many[0] and many[1].endswith("and 6 more PDFs")
    locked = bytearray(_zip({"good.pdf": PDF, "locked.pdf": PDF}))   # the second one's checksum is wrong
    at = locked.rindex(b"PK\x01\x02") + 16
    locked[at] ^= 1
    text, note, _ = readers.archive_text(bytes(locked), 60)
    assert "Company 2" in text and note.startswith("PDF 2 not read")
    monkeypatch.setattr(readers, "MAX_ARCHIVE_BYTES", len(PDF) + 10)
    assert readers.archive_text(_zip({"a.pdf": PDF, "b.pdf": PDF}), 60)[1] == "read the first 1 of 2 PDFs"


def _ddoc(files: Dict[str, bytes]) -> bytes:
    inside = "".join(f'<DataFile ContentType="EMBEDDED_BASE64" Filename="{name}" Id="D{n}" MimeType="x">{base64.encodebytes(data).decode()}</DataFile>'
                     for n, (name, data) in enumerate(files.items()))
    return f'<?xml version="1.0" encoding="UTF-8"?>\n<SignedDoc format="DIGIDOC-XML" version="1.3">{inside}<Signature>AAAA</Signature></SignedDoc>'.encode()


def test_an_older_signed_container_gives_the_text_of_its_pdfs() -> None:
    """DDOC: XML with its files in Base64. Read as HTML, the Base64 was stored as the page's text."""
    body = _ddoc({"a > b.PDF": PDF, "data.xml": b"<x/>"})
    result = _fetch(lambda request: httpx.Response(200, content=body, headers={"content-type": "application/binary"}))
    assert result.tier_used == "ARCHIVE" and result.raw_payload == body and result.error_message == "1 files other than PDFs not read"
    assert "Company 2" in result.markdown_content and "JVBER" not in result.markdown_content


def test_a_container_inside_a_container_is_opened(monkeypatch: pytest.MonkeyPatch) -> None:
    for body in (_ddoc({"a.ddoc": _ddoc({"report.pdf": PDF})}), _zip({"a.asice": _zip({"mimetype": b"x", "report.pdf": PDF})})):
        assert "Company 2" in readers.archive_text(body, 60)[0]
    many = _zip({**{f"{i}.txt": b"x" for i in range(100)}, "a.ddoc": _ddoc({"O'Neill.pdf": PDF})})
    monkeypatch.setattr(readers, "MAX_ARCHIVE_BYTES", 20 * len(PDF))   # an even share for each file would cut it short
    assert "Company 2" in readers.archive_text(many, 60)[0]
    text, note, _ = readers.archive_text(_zip({"a.pdf": PDF, "b.zip": b"PK\x03\x04 broken"}), 60)
    assert "Company 2" in text and note == "1 files other than PDFs not read"


@pytest.mark.parametrize("filler", [b"<DataFile ", b'<DataFile a="', b"<DataFile a='x' "])
def test_a_hostile_signed_container_is_passed_over_quickly(filler: bytes) -> None:
    started = time.monotonic()
    with pytest.raises(ValueError):
        readers.archive_text(b"<SignedDoc " + filler * 100_000, 60)
    with pytest.raises(ValueError):
        readers.archive_text(b"<SignedDoc <DataFile " + b"a='x' " * 1_000_000, 60)
    assert time.monotonic() - started < 5


def test_an_archive_without_pdfs_is_stored_without_text() -> None:
    body = _zip({"word/document.xml": b"x" * 5000})
    result = _fetch(lambda request: httpx.Response(200, content=body, headers={"content-type": "application/octet-stream"}))
    assert result.markdown_content is None and result.raw_payload == body and result.error_message == "archive not read: no PDF among its 1 files"


def test_a_pdf_served_as_another_type_is_read_as_one() -> None:
    result = _fetch(lambda request: httpx.Response(200, content=PDF, headers={"content-type": "application/octet-stream"}))
    assert result.tier_used == "PDF" and "Company 2" in result.markdown_content


def test_the_etag_and_last_modified_headers_are_kept() -> None:
    headers = {"content-type": "application/pdf", "ETag": '"abc"', "Last-Modified": "Mon, 09 Nov 2026 10:00:00 GMT"}
    result = _fetch(lambda request: httpx.Response(200, content=b"%PDF-1.4 broken", headers=headers))
    assert (result.etag, result.last_modified) == ('"abc"', "Mon, 09 Nov 2026 10:00:00 GMT")
    assert _fetch(_html(f"<p>{WORDS}</p>")).etag is None


def _sitemaps(files: Dict[str, bytes], origin: str = "https://a.test") -> Any:
    async def run() -> Any:
        served = lambda request: httpx.Response(200, content=files[str(request.url)]) if str(request.url) in files else httpx.Response(404)  # noqa: E731
        async with HarvesterCascade(client=httpx.AsyncClient(transport=httpx.MockTransport(served))) as fetcher:
            return await fetcher.sitemap_entries(origin)

    return asyncio.run(run())


def _urlset(*urls: str) -> bytes:
    return ("<urlset>" + "".join(f"<url><loc>{url}</loc></url>" for url in urls) + "</urlset>").encode()


def test_sitemaps_come_from_robots_or_the_default_path_and_indexes_are_followed_within_the_file_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    import gzip

    index = lambda *locs: ("<sitemapindex>" + "".join(f"<sitemap><loc>{loc}</loc><lastmod>{mod}</lastmod></sitemap>" for loc, mod in locs) + "</sitemapindex>").encode()  # noqa: E731
    files = {
        "https://a.test/robots.txt": b"User-agent: *\nDisallow: /\nSitemap: https://a.test/index.xml\nSitemap: https://a.test/bad.xml\n",
        "https://a.test/index.xml": index(("https://a.test/old.xml", "2025-01-01"), ("https://a.test/new.xml.gz", "2026-11-01"), ("https://a.test/deeper.xml", "")),
        "https://a.test/bad.xml": b"<html>not a sitemap</html>",
        "https://a.test/new.xml.gz": gzip.compress(_urlset("https://a.test/n1", "https://a.test/n2")),
        "https://a.test/old.xml": _urlset("https://a.test/o1"),
        "https://a.test/deeper.xml": index(("https://a.test/deep.xml", ""), ("https://a.test/index.xml", "")),   # an index in an index, and a loop
        "https://a.test/deep.xml": _urlset("https://a.test/d1"),
    }
    entries, read, failed = _sitemaps(files)
    assert [url for url, _ in entries] == ["https://a.test/n1", "https://a.test/n2", "https://a.test/o1", "https://a.test/d1"] and (read, failed) == (5, 1)
    # No robots.txt (or one naming no sitemap): /sitemap.xml. Nothing there either: one failure, no exception.
    assert _sitemaps({"https://b.test/sitemap.xml": _urlset("https://b.test/x")}, "https://b.test") == ([("https://b.test/x", "")], 1, 0)
    assert _sitemaps({}, "https://c.test") == ([], 0, 1)
    # At most MAX_SITEMAP_FILES files a site, the newest an index lists first.
    monkeypatch.setattr(cascade_module, "MAX_SITEMAP_FILES", 2)
    entries, read, failed = _sitemaps(files)
    assert [url for url, _ in entries] == [] and (read, failed) == (1, 1)
    del files["https://a.test/bad.xml"]
    files["https://a.test/robots.txt"] = b"Sitemap: https://a.test/index.xml\n"
    entries, read, failed = _sitemaps(files)
    assert [url for url, _ in entries] == ["https://a.test/n1", "https://a.test/n2"] and (read, failed) == (2, 0)


@pytest.mark.parametrize("url", ["http://localhost:8080/admin", "http://169.254.169.254/latest/meta-data/", "http://10.0.0.5/", "http://[::1]/", "http://db.internal/"])
def test_private_addresses_are_refused(url: str) -> None:
    with pytest.raises(BlockedAddress):
        check_public(url)
    with pytest.raises(BlockedAddress):
        _fetch(lambda request: pytest.fail("a request was sent"), url=url)


def test_public_addresses_pass() -> None:
    check_public("https://www.example.org/")
    check_public("http://8.8.8.8/")


def test_a_redirect_to_a_private_address_is_refused() -> None:
    async def run() -> None:
        await cascade_module._guard_request(httpx.Request("GET", "http://169.254.169.254/"))

    with pytest.raises(BlockedAddress):
        asyncio.run(run())


def test_the_cascade_times_its_phases_and_counts_timeouts() -> None:
    def server(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/slow":
            raise httpx.ReadTimeout("slow", request=request)
        return _html(f"<p>{WORDS}</p>")(request)

    async def run() -> HarvesterCascade:
        fetcher = HarvesterCascade(client=httpx.AsyncClient(transport=httpx.MockTransport(server)))
        assert (await fetcher.fetch("https://a.test/x")).word_count > 100
        assert (await fetcher.fetch("https://a.test/slow")).raw_payload == b""
        return fetcher

    fetcher = asyncio.run(run())
    assert fetcher.timings["http"] > 0 and fetcher.timings["extract_html"] > 0
    assert fetcher.counts == {"connect_timeouts": 0, "read_timeouts": 1, "browser_timeouts": 0, "browser_launches": 0, "browser_pages": 0,
                              "browser_relaunches": 0, "decoded_non_utf8": 0, "reader_crashes": 0, "reader_timeouts": 0,
                              "impersonate_tries": 0, "impersonate_served": 0, "impersonate_failures": 0, "browser_requests_skipped": 0,
                              "browser_requests_private": 0, "browser_shadow_pages": 0, "browser_api_pages": 0}


def test_a_timeout_is_flagged_and_one_call_can_ask_for_longer_limits() -> None:
    limits: List[tuple] = []

    def server(request: httpx.Request) -> httpx.Response:
        limits.append((request.extensions["timeout"]["connect"], request.extensions["timeout"]["read"]))
        if request.url.path == "/slow":
            raise httpx.ReadTimeout("slow", request=request)
        if request.url.path == "/dead":
            raise httpx.ConnectTimeout("dead", request=request)
        return httpx.Response(404, text="gone")

    async def run() -> Any:
        fetcher = HarvesterCascade(client=httpx.AsyncClient(transport=httpx.MockTransport(server)))
        results = [await fetcher.fetch("https://a.test/slow"), await fetcher.fetch("https://a.test/slow", timeout=90, connect=20),
                   await fetcher.fetch("https://a.test/dead"), await fetcher.fetch("https://a.test/gone")]
        return results, fetcher

    (slow, slower, dead, gone), fetcher = asyncio.run(run())
    assert slow.timed_out and slower.timed_out and dead.timed_out and not gone.timed_out
    assert limits == [(10.0, 30.0), (20.0, 90.0), (10.0, 30.0), (10.0, 30.0)]
    assert fetcher.counts["connect_timeouts"] == 1 and fetcher.counts["read_timeouts"] == 2


def test_each_fetch_reports_its_own_wait_for_the_hosts_turn() -> None:
    from frontier_crawler.harvester.throttle import HostThrottle

    async def run() -> List[ScrapeResult]:
        fetcher = HarvesterCascade(client=httpx.AsyncClient(transport=httpx.MockTransport(_html(f"<p>{WORDS}</p>"))), throttle=HostThrottle(0.5))   # 0.5: starting the reader processes in the first fetch can take longer than 0.05
        return [await fetcher.fetch("https://a.test/x"), await fetcher.fetch("https://a.test/y")]

    first, second = asyncio.run(run())
    assert first.throttle_wait < 0.02 and second.throttle_wait > 0.03


def test_a_timer_fault_does_not_break_a_fetch() -> None:
    class Broken(dict):
        def __setitem__(self, key: Any, value: Any) -> None:
            raise RuntimeError("timer fault")

    async def run() -> ScrapeResult:
        fetcher = HarvesterCascade(client=httpx.AsyncClient(transport=httpx.MockTransport(_html(f"<p>{WORDS}</p>"))))
        fetcher.timings = Broken()
        return await fetcher.fetch("https://a.test/x")

    assert asyncio.run(run()).word_count > 100


class FakeChromium:
    """Stands in for playwright.async_api, offline. A URL says what its page does: "bad" fails to load,
    "dies" kills the browser while loading (every time; "dies-once" only the first time), "slow" takes a moment,
    "hangs" never answers the first time."""

    class Error(Exception):
        pass

    class TimeoutError(Error):
        pass

    def __init__(self, fail_launches: int = 0) -> None:
        self.fail_launches = fail_launches
        self.drivers: List[Any] = []
        self.browsers: List[Any] = []
        self.contexts: List[Any] = []
        self.died: List[str] = []
        self.loads: List[str] = []
        self.waits: List[tuple] = []
        self.routes: List[Any] = []
        self.listeners: List[tuple] = []
        self.scripts: List[str] = []
        self.active = self.peak = 0

    def async_playwright(self) -> Any:
        fake = self

        class Page:
            def __init__(self, browser: Any) -> None:
                self.browser, self.url = browser, ""

            async def goto(self, url: str, wait_until: str, timeout: int) -> Any:
                fake.loads.append(wait_until)
                fake.active += 1
                fake.peak = max(fake.peak, fake.active)
                try:
                    await asyncio.sleep(0.01 if "slow" in url else 0)
                    if "hangs" in url and url not in fake.died:
                        fake.died.append(url)
                        await asyncio.sleep(60)
                    if not self.browser.connected:
                        raise fake.Error("Target page, context or browser has been closed")
                    if "dies" in url and not ("once" in url and url in fake.died):
                        fake.died.append(url)
                        self.browser.connected = False
                        raise fake.Error("Target page, context or browser has been closed")
                    if "bad" in url:
                        raise fake.Error("net::ERR_NAME_NOT_RESOLVED")
                    if "timesout" in url:
                        raise fake.TimeoutError(f"Timeout {timeout}ms exceeded")
                    self.url = url
                    return type("Response", (), {"status": 200})()
                finally:
                    fake.active -= 1

            async def wait_for_load_state(self, state: str, timeout: int) -> None:
                fake.waits.append((state, timeout))
                if "busy" in self.url:
                    raise fake.TimeoutError(f"Timeout {timeout}ms exceeded")

            def on(self, event: str, listener: Any) -> None:
                fake.listeners.append((event, listener))

            async def evaluate(self, script: str) -> Any:
                fake.scripts.append(script)
                if "shadowRoot" in script and "shadow" in self.url:
                    return "<html><body>rendered text<x-card><shadow-root>" + WORDS + "</shadow-root></x-card></body></html>"
                return None

            async def inner_text(self, selector: str) -> str:
                return "rendered\u200b text"

            async def content(self) -> str:
                return "<html><body>rendered text</body></html>"

        class Context:
            def __init__(self, browser: Any) -> None:
                self.browser, self.closed = browser, False

            async def route(self, pattern: str, handler: Any) -> None:
                fake.routes.append(handler)

            async def new_page(self) -> Any:
                return Page(self.browser)

            async def close(self) -> None:
                self.closed = True

        class Browser:
            def __init__(self) -> None:
                self.connected = True

            def is_connected(self) -> bool:
                return self.connected

            async def new_context(self, user_agent: str) -> Any:
                if not self.connected:
                    raise fake.Error("Browser has been closed")
                fake.contexts.append(Context(self))
                return fake.contexts[-1]

            async def close(self) -> None:
                self.connected = False

        class Driver:
            def __init__(self) -> None:
                self.stopped = False
                self.chromium = self

            async def start(self) -> Any:
                fake.drivers.append(self)
                return self

            async def launch(self, headless: bool) -> Any:
                if fake.fail_launches:
                    fake.fail_launches -= 1
                    raise fake.Error("chromium failed to start")
                fake.browsers.append(Browser())
                return fake.browsers[-1]

            async def stop(self) -> None:
                self.stopped = True

        return Driver()


@pytest.fixture
def chromium(monkeypatch: pytest.MonkeyPatch) -> FakeChromium:
    import types

    fake = FakeChromium()
    module = types.ModuleType("playwright.async_api")
    module.Error, module.TimeoutError, module.async_playwright = fake.Error, fake.TimeoutError, fake.async_playwright
    monkeypatch.setitem(__import__("sys").modules, "playwright", types.ModuleType("playwright"))
    monkeypatch.setitem(__import__("sys").modules, "playwright.async_api", module)
    return fake


def _render(urls: List[str], browser_slots: int = 4) -> Any:
    """Render the URLs through the browser tier at once; return (results, cascade) after the cascade closed."""

    async def run() -> Any:
        async with HarvesterCascade(browser_slots=browser_slots) as fetcher:
            results = []
            for batch in urls:
                results += await asyncio.gather(*(fetcher._browser(url, None, 200) for url in batch.split()))
        return results, fetcher

    return asyncio.run(run())


def _browser_counts(fetcher: HarvesterCascade) -> dict:
    lifecycle = ("browser_timeouts", "browser_launches", "browser_pages", "browser_relaunches")
    return {key: value for key, value in fetcher.counts.items() if key in lifecycle}


def test_one_browser_serves_every_page_and_each_context_is_closed(chromium: FakeChromium) -> None:
    results, fetcher = _render(["https://a.test/1 https://a.test/2 https://a.test/3", "https://a.test/4 https://a.test/bad"])
    assert [bool(r.raw_payload) for r in results] == [True, True, True, True, False]
    assert results[0].tier_used == "HEADLESS_PLAYWRIGHT" and results[0].markdown_content == "rendered text"
    assert "ERR_NAME_NOT_RESOLVED" in results[4].error_message
    assert len(chromium.browsers) == 1 and len(chromium.contexts) == 5 and all(c.closed for c in chromium.contexts)
    assert _browser_counts(fetcher) == {"browser_timeouts": 0, "browser_launches": 1, "browser_pages": 5, "browser_relaunches": 0}


def test_a_page_loads_once_and_waits_a_moment_for_its_requests_to_settle(chromium: FakeChromium) -> None:
    results, _ = _render(["https://a.test/1 https://a.test/busy"])
    assert all(r.raw_payload for r in results) and not any(r.timed_out for r in results)   # one that never settles is taken as it is
    assert chromium.loads == ["domcontentloaded", "domcontentloaded"] and chromium.waits == [("networkidle", 6000)] * 2


def test_a_page_load_timeout_is_flagged_and_leaves_the_browser_running(chromium: FakeChromium) -> None:
    results, fetcher = _render(["https://a.test/timesout https://a.test/1"])
    assert results[0].timed_out and "Timeout 30000ms" in results[0].error_message and not results[1].timed_out
    assert len(chromium.browsers) == 1 and fetcher.counts["browser_timeouts"] == 1


def test_closing_the_cascade_closes_browser_and_playwright(chromium: FakeChromium) -> None:
    _render(["https://a.test/1"])
    assert not chromium.browsers[0].connected and chromium.drivers[0].stopped


def test_a_rendered_page_skips_private_addresses_trackers_and_images_and_counts_its_backend_replies(chromium: FakeChromium) -> None:
    class Route:
        def __init__(self, url: str, kind: str) -> None:
            self.request = type("Request", (), {"url": url, "resource_type": kind})()
            self.done = ""

        async def abort(self) -> None:
            self.done = "aborted"

        async def continue_(self) -> None:
            self.done = "sent"

    _, fetcher = _render(["https://a.test/1"])
    routes = [Route("http://10.0.0.1/admin", "fetch"), Route("https://www.google-analytics.com/g", "script"),
              Route("https://a.test/logo.png", "image"), Route("https://a.test/app.js", "script"), Route("https://a.test/site.css", "stylesheet")]

    async def screen() -> None:
        for route in routes:
            await chromium.routes[0](route)

    asyncio.run(screen())
    assert [route.done for route in routes] == ["aborted", "aborted", "aborted", "sent", "sent"]
    assert fetcher.counts["browser_requests_private"] == 1 and fetcher.counts["browser_requests_skipped"] == 2
    assert is_tracker("stats.g.doubleclick.net") and not is_tracker("doubleclick.net.example.com") and not is_tracker("")

    def reply(kind: str, content_type: str) -> Any:
        return type("Reply", (), {"url": "https://a.test/api", "headers": {"content-type": content_type},
                                  "request": type("Request", (), {"resource_type": kind})()})()

    assert [event for event, _ in chromium.listeners] == ["response"]
    noted: List[str] = []
    for sample in (reply("xhr", "application/json"), reply("fetch", "text/html"), reply("document", "application/json"), None):
        cascade_module._note_api(sample, noted)   # None: a reply that cannot be read is skipped, not raised
    assert noted == ["https://a.test/api"]


def test_open_shadow_roots_are_read_into_the_stored_html_and_its_text(chromium: FakeChromium) -> None:
    async def run() -> ScrapeResult:
        shell = lambda request: httpx.Response(200, content=b'<html><body><x-card></x-card></body></html>', headers={"content-type": "text/html"})  # noqa: E731
        async with HarvesterCascade(client=httpx.AsyncClient(transport=httpx.MockTransport(shell))) as fetcher:
            return await fetcher.fetch("https://a.test/shadow")

    result = asyncio.run(run())
    assert result.tier_used == "HEADLESS_PLAYWRIGHT" and result.shadow and b"<shadow-root>" in result.raw_payload
    assert result.word_count >= 150   # the shadow root's text, which inner_text alone missed
    plain, _ = _render(["https://a.test/1"])
    assert not plain[0].shadow and plain[0].markdown_content == "rendered text"   # zero-width characters are dropped


def test_a_browser_that_dies_is_relaunched_and_the_page_retried(chromium: FakeChromium) -> None:
    results, fetcher = _render(["https://a.test/dies-once"])
    assert results[0].raw_payload and len(chromium.browsers) == 2 and chromium.drivers[0].stopped
    assert all(c.closed for c in chromium.contexts)
    assert _browser_counts(fetcher) == {"browser_timeouts": 0, "browser_launches": 2, "browser_pages": 1, "browser_relaunches": 1}


def test_a_second_death_fails_the_page_and_the_next_page_launches_afresh(chromium: FakeChromium) -> None:
    results, fetcher = _render(["https://a.test/dies", "https://a.test/after"])
    assert results[0].raw_payload == b"" and results[0].http_status == 200 and "has been closed" in results[0].error_message
    assert results[1].raw_payload and len(chromium.browsers) == 3
    assert all(d.stopped for d in chromium.drivers) and all(c.closed for c in chromium.contexts)
    assert _browser_counts(fetcher) == {"browser_timeouts": 0, "browser_launches": 3, "browser_pages": 2, "browser_relaunches": 2}


def test_pages_on_a_browser_that_died_together_relaunch_it_once(chromium: FakeChromium) -> None:
    results, fetcher = _render(["https://a.test/1", "https://a.test/slow-1 https://a.test/slow-2 https://a.test/dies-once"])
    assert all(r.raw_payload for r in results) and len(chromium.browsers) == 2
    assert fetcher.counts["browser_relaunches"] == 1


def test_a_browser_found_disconnected_is_replaced_before_use(chromium: FakeChromium) -> None:
    async def run() -> HarvesterCascade:
        async with HarvesterCascade() as fetcher:
            assert (await fetcher._browser("https://a.test/1", None, 200)).raw_payload
            chromium.browsers[0].connected = False
            assert (await fetcher._browser("https://a.test/2", None, 200)).raw_payload
        return fetcher

    fetcher = asyncio.run(run())
    assert len(chromium.browsers) == 2 and chromium.drivers[0].stopped and fetcher.counts["browser_relaunches"] == 1


def test_a_failed_launch_stops_playwright_and_is_tried_once_more(chromium: FakeChromium) -> None:
    chromium.fail_launches = 2
    results, fetcher = _render(["https://a.test/1", "https://a.test/2"])
    assert results[0].raw_payload == b"" and "chromium failed to start" in results[0].error_message
    assert results[1].raw_payload and all(d.stopped for d in chromium.drivers) and len(chromium.drivers) == 3


def test_browser_slots_cap_pages_rendering_at_once(chromium: FakeChromium) -> None:
    results, _ = _render([" ".join(f"https://a.test/slow-{i}" for i in range(6))], browser_slots=2)
    assert all(r.raw_payload for r in results) and chromium.peak == 2


def test_a_hung_browser_is_discarded_and_the_page_retried(chromium: FakeChromium, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cascade_module, "BROWSER_HUNG_SECONDS", 0.05)
    results, fetcher = _render(["https://a.test/hangs"])
    assert results[0].raw_payload and len(chromium.browsers) == 2 and chromium.drivers[0].stopped
    assert all(c.closed for c in chromium.contexts) and fetcher.counts["browser_relaunches"] == 1


def test_a_page_of_a_render_site_goes_to_the_browser_even_with_text_and_links(monkeypatch: pytest.MonkeyPatch) -> None:
    page = _html("".join(f'<a href="/n/{i}">n</a>' for i in range(12)) + f"<p>{WORDS}</p>")

    async def run(url: str) -> List[str]:
        browser: List[str] = []
        async with HarvesterCascade(client=httpx.AsyncClient(transport=httpx.MockTransport(page)), render_sites=frozenset({"b.test"})) as fetcher:
            async def fake_browser(url: str, *_: Any) -> ScrapeResult:
                browser.append(url)
                return ScrapeResult(url, 0, b"", None, 0, "HEADLESS_PLAYWRIGHT", "browser got nothing")

            monkeypatch.setattr(fetcher, "_browser", fake_browser)
            result = await fetcher.fetch(url)
        assert result.word_count >= 150   # the plain page is kept when the browser gets nothing
        return browser

    assert asyncio.run(run("https://www.b.test/x")) == ["https://www.b.test/x"]
    assert asyncio.run(run("https://notb.test/x")) == [] and asyncio.run(run("https://a.test/x")) == []

"""Checks for the crawl queue: link extraction, how the next URLs are chosen, and a crawl against a fake site. No network."""

from __future__ import annotations

import asyncio
import dataclasses
import datetime as dt
import heapq
import json
import math
import random
import re
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from frontier_crawler import frontier as frontier_module
from frontier_crawler.frontier import (
    DEFAULT_LINK_BASE, DOMAIN_HALF, GENERATION_DECAY, HOP_DECAY, HOST_HALF, HOST_ROUND_SHARE, MAX_IN_FLIGHT_PER_HOST, NEW_DOMAIN_SHARE, RETEST_SHARE, Frontier, Seed, crawl,
    fetch_yield, link_base, load_seeds, registered_domain,
)
from frontier_crawler.harvester.readers import extract_links, normalise
from frontier_crawler.judge import questions as judging
from frontier_crawler.pipeline import Engine
from frontier_crawler.storage.store import LocalStore
from frontier_crawler.harvester.cascade import ScrapeResult
import pyarrow.parquet as pq
import pytest

NOW = dt.datetime(2026, 11, 9, 20, 0, tzinfo=dt.timezone.utc)
TEXT = "The port authority published the berth schedule and the tariff for bulk cargo. " * 12


def release(frontier: Frontier, entry: Dict[str, Any]) -> None:
    """Put an entry from take() back unfetched, so a test can take again and see how the ranking moved. The crawl never
    puts one back."""
    host, line = flight = frontier._in_flight.pop(entry["url"])
    frontier._unhold(flight)
    frontier._flight_seed[entry["seed_id"]] -= 1
    frontier._tags.pop(entry["url"], None)
    if entry["status"] == "retry":
        frontier._retry_flight -= 1
        frontier._retry[entry["url"]] = entry
    else:
        frontier._taken_by_seed[entry["seed_id"]] -= 1
        frontier._enqueue(entry)
    frontier._check(entry["seed_id"])
    frontier._push_all(frontier._groups_by_host.get(host, []) + frontier._groups_by_line.get(line, []))


def _seed(sid: str, url: str, **kwargs: Any) -> Seed:
    return Seed(id=sid, entity=sid, urls=(url,), **kwargs)


def test_links_are_absolute_distinct_and_skip_assets_and_share_buttons() -> None:
    html = b"""<html><body>
      <a href="/notices/1.pdf">Notice 1</a> <a href="/notices/1.pdf#page=2">again</a>
      <a href="https://other.test/data?id=7">Data</a> <a href="logo.png">logo</a>
      <a href="mailto:x@a.test">mail</a> <a href="https://www.facebook.com/sharer/sharer.php?u=x">share</a>
      <a href="https://www.facebook.com/SomePortAuthority">page</a> <a href="#top">top</a>
      <a href="http://[bad">broken</a> <a href="//[::1">broken too</a></body></html>"""
    links, unparseable = extract_links(html, "https://A.test/notices/")
    assert unparseable == ["http://[bad", "//[::1"]
    assert links == [
        ("https://a.test/notices/1.pdf", "Notice 1"),
        ("https://other.test/data?id=7", "Data"),
        ("https://www.facebook.com/SomePortAuthority", "page"),
    ]
    assert normalise("ftp://a.test/x") == "" and normalise("HTTPS://A.Test") == "https://a.test/"


def _content(url: str = "", tier: str = "DOM_TRAFILATURA") -> Dict[str, Any]:
    return {"outcome": "stored", "http_status": 200, "url_final": url, "tier_used": tier, "word_count": 100}


DEAD = {"outcome": "error_page", "http_status": 404, "block_marker": "http 404"}


def _page_row(url: str, links: str) -> Dict[str, Any]:
    """A stored HTML page as Engine.fetch returns it, with its links extracted."""
    return {**_content(url), "fetch_id": "f-" + url, "content_type": "text/html", "links": extract_links(f"<html><body>{links}</body></html>".encode(), url)}


def test_a_round_spreads_across_hosts_and_lines() -> None:
    frontier = Frontier()
    seeds = [_seed("big", "https://big.test/"), _seed("small", "https://small.test/")]
    frontier.add_seeds(seeds, NOW)
    frontier.mark(frontier.entry("https://big.test/"), _content("https://big.test/"), None, NOW)
    for i in range(40):
        frontier._add(f"https://big.test/p{i}", "big", "big", 1, 1.0, NOW)
    for i in range(3):
        frontier._add(f"https://new{i}.test/", "big", "big", 1, 0.2, NOW, crossing=True)
    picks = frontier.select(10, seeds, NOW.date())
    hosts = [entry["host"] for entry in picks]
    # One host may take a tenth of a round (at least 2), so its 40 strong links do not fill the round,
    # and the round is left short rather than padded from that host.
    assert hosts.count("big.test") == 2 and len(picks) == 6
    assert {"new0.test", "new1.test", "new2.test", "small.test"} <= set(hosts)


def test_priority_falls_with_what_is_already_held_and_with_a_fading_yield() -> None:
    frontier = Frontier()
    frontier.add_seeds([_seed("s", "https://a.test/")], NOW)
    frontier._add("https://a.test/1", "s", "s", 1, 1.0, NOW)
    entry = frontier.entry("https://a.test/1")
    full = frontier.priority(entry, 1.0)
    assert frontier.priority(entry, 1.0, extra_host=100) == full / 2
    assert frontier.priority(entry, 1.0, extra_line=100) == full / 2
    assert frontier.priority(entry, 3.0) == 3 * full
    frontier.line("s")["yield"] = 0.5
    assert frontier.priority(entry, 1.0) == full / 2


def test_registered_domains_damp_together_and_a_new_subdomain_is_not_new_ground() -> None:
    assert registered_domain("www.example.com") == registered_domain("example.com") == "example.com"
    assert registered_domain("a.b.example.co.uk") == "example.co.uk"
    assert registered_domain("192.0.2.1") == "192.0.2.1" and registered_domain("a.test") == "a.test"   # no answer: the host
    frontier = Frontier(hosts=[{"host": "www.example.com", "fetches": 200}])
    seeds = [_seed("s", "https://www.example.com/")]
    frontier.add_seeds(seeds, NOW)
    frontier._add("https://docs.example.com/", "s", "s", 1, 1.0, NOW)
    frontier._add("https://example.org/", "s", "s", 1, 0.3, NOW)
    docs, org = frontier.entry("https://docs.example.com/"), frontier.entry("https://example.org/")
    # docs.example.com was never fetched itself, but its domain has DOMAIN_HALF fetches: its priority halves.
    assert frontier.priority(docs, 1.0) == frontier.priority({**docs, "host": "docs.example.net"}, 1.0) / 2
    # The share kept for new domains goes to example.org, though the new subdomain ranks higher.
    assert [e["url"] for e in frontier.select(1, seeds, NOW.date())] == ["https://example.org/"]
    assert frontier.take(seeds, NOW.date()) is docs
    # A fetch only lowers the groups of its domain, so it pushes nothing: they are re-scored when they reach the top.
    for i in range(300):
        frontier._add(f"https://sub{i}.example.com/", "s", "s", 1, 1.0, NOW)
    frontier.take(seeds, NOW.date())
    pushed = len(frontier._heap)
    frontier.mark(docs, _content(), None, NOW)
    assert len(frontier._heap) == pushed and frontier._domain_fetches["example.com"] == 201
    expected = reference_take(frontier, seeds, NOW.date(), False)
    assert frontier.take(seeds, NOW.date()) is expected


def test_a_site_factor_sinks_or_lifts_a_registered_domain_and_its_subdomains() -> None:
    frontier = Frontier()
    seeds = [_seed("s", "https://www.example.com/"), _seed("t", "https://example.org/")]
    frontier.add_seeds(seeds, NOW)
    frontier._add("https://docs.example.com/", "s", "s", 0, 1.0, NOW)
    today = NOW.date()
    frontier.steer({"example.com": 0.5})
    assert frontier.by_seed(seeds, today)[1] == {"s": 0.5, "t": 1.0}
    assert frontier.select(3, seeds, today)[0]["url"] == "https://example.org/"
    assert frontier.take(seeds, today)["url"] == "https://example.org/"
    frontier.steer({"example.com": 3.0})
    assert frontier.by_seed(seeds, today)[1] == {"s": 3.0, "t": 1.0}
    assert frontier.take(seeds, today)["host"].endswith("example.com")


def test_a_site_factor_of_zero_is_never_taken_and_comes_back_when_raised() -> None:
    frontier = Frontier()
    seeds = [_seed("s", "https://www.example.com/"), _seed("t", "https://example.org/")]
    frontier.add_seeds(seeds, NOW)
    frontier._add("https://docs.example.com/a", "s", "s", 1, 1.0, NOW)
    frontier._add("https://docs.example.com/b", "s", "s", 1, 1.0, NOW)
    frontier._add("https://new.example.com/", "t", "t", 1, 1.0, NOW, crossing=True)   # would spawn a line on example.com
    today = NOW.date()
    frontier.mark(frontier.entry("https://www.example.com/"), {"outcome": "error", "timed_out": True}, None, NOW)   # waits for its retry
    assert frontier.count("retry") == 1
    queued = frontier.count("queued")
    frontier.steer({"example.com": 0.0})
    assert [e["url"] for e in frontier.select(10, seeds, today)] == ["https://example.org/"]
    for turn in (0, round(1 / NEW_DOMAIN_SHARE) - 1, round(1 / RETEST_SHARE) - 1) * 20:   # ranked, new-domain and re-test turns
        frontier._takes = turn
        taken = frontier.take(seeds, today)
        assert taken is not None and taken["url"] == "https://example.org/"
        release(frontier, taken)
    assert frontier.take_retry(seeds, today) is None and frontier.spawned == 0
    assert frontier.count("queued") == queued   # nothing left the queue
    frontier.steer({"example.com": 2.0})
    assert {e["host"] for e in frontier.select(10, seeds, today)} >= {"docs.example.com", "new.example.com"}
    assert frontier.take_retry(seeds, today) is not None


def test_expired_or_removed_seeds_are_not_followed() -> None:
    frontier = Frontier()
    old = _seed("old", "https://old.test/", until=dt.date(2026, 11, 1))
    live = _seed("live", "https://live.test/")
    frontier.add_seeds([old, live, _seed("gone", "https://gone.test/")], NOW)
    assert [entry["url"] for entry in frontier.select(5, [old, live], NOW.date())] == ["https://live.test/"]


def test_host_counts_record_what_fetching_took(tmp_path: Path) -> None:
    frontier = Frontier()
    frontier.add_seeds([_seed("s", "https://a.test/")], NOW)
    rows = [_content(tier="PDF"), _content(), {"outcome": "error_page", "http_status": 403, "block_marker": "http 403"}, DEAD]
    for i, row in enumerate(rows):
        frontier._add(f"https://a.test/{i}", "s", "s", 0, 1.0, NOW)
        frontier.mark(frontier.entry(f"https://a.test/{i}"), row, None, NOW)
    store = LocalStore(tmp_path / "store")
    store.put_many(frontier.save(tmp_path / "w"), "state")
    import pyarrow.parquet as pq
    (host,) = pq.read_table(tmp_path / "store" / "state" / "hosts.parquet").to_pylist()
    assert host == {"host": "a.test", "fetches": 4, "content": 2, "heavy": 1, "refused": 1, "errors": 0, "error_pages": 1, "sitemap_read_at": None,
                    "crawl_delay_s": None}
    assert frontier.line("s")["content"] == 2


def test_a_new_site_with_content_becomes_its_own_line() -> None:
    frontier = Frontier()
    frontier.add_seeds([_seed("s", "https://a.test/")], NOW)
    root = frontier.entry("https://a.test/")
    row = _page_row("https://a.test/", '<a href="https://b.test/x">b</a> <a href="https://b.test/y">b2</a> <a href="https://c.test/">c</a>')
    frontier.mark(root, row, None, NOW)
    frontier.add_links(root, row, None, NOW)
    bx = frontier.entry("https://b.test/x")
    assert bx["line_id"] == "s" and bx["crossing"]             # not a line yet: nothing is known about the site

    frontier.mark(bx, _content("https://b.test/x"), None, NOW)
    assert frontier.spawned == 1 and bx["line_id"] == "s:b.test" and bx["hops"] == 0
    assert frontier.line("s:b.test")["parent_line"] == "s" and frontier.line("s:b.test")["seed_id"] == "s"
    assert frontier.entry("https://b.test/y")["line_id"] == "s:b.test"   # the other queued link to that site moved with it
    # A line's record is its own pages: the find is the new line's first fetch, not the finder's.
    assert frontier.line("s")["fetches"] == frontier.line("s")["content"] == 1
    assert frontier.line("s:b.test")["fetches"] == frontier.line("s:b.test")["content"] == 1

    frontier.mark(frontier.entry("https://c.test/"), DEAD, None, NOW)
    assert frontier.spawned == 1 and frontier.line("s:c.test") is None   # a dead site starts nothing
    assert frontier.line("s")["fetches"] == 1 and frontier.line("s")["yield"] == 1.0   # and counts toward no line
    assert frontier._hosts["c.test"]["fetches"] == 1 and frontier._hosts["c.test"]["error_pages"] == 1   # only its host


def test_a_crossing_out_or_awaited_is_not_held_against_the_line_that_found_it() -> None:
    frontier = Frontier()
    seeds = [_seed("s", "https://a.test/")]
    frontier.add_seeds(seeds, NOW)
    root = frontier.take(seeds, NOW.date())
    row = _page_row(root["url"], '<a href="https://b.test/">b</a> <a href="https://c.test/">c</a>')
    frontier.mark(root, row, None, NOW)
    frontier.add_links(root, row, None, NOW)
    b, c = frontier.take(seeds, NOW.date()), frontier.take(seeds, NOW.date())
    assert {b["host"], c["host"]} == {"b.test", "c.test"}
    assert frontier._flight_line.get("s", 0) == 0 and frontier._flight_host["b.test"] == 1   # held against its host only
    frontier.expect_judgement("f-c", "s")
    frontier.mark(c, {**DEAD, "fetch_id": "f-c"}, None, NOW)
    frontier.judged("f-c", _Answers(0.0))  # type: ignore[arg-type]   # a dead find: nothing for its judgement to move
    assert frontier.line("s")["yield"] == 1.0 and frontier.line("s")["fetches"] == 1 and frontier._judging == {}
    frontier.mark(b, _content(), None, NOW)
    assert set(frontier._flight_host.values()) == {0} and set(frontier._flight_line.values()) == {0}


def test_a_line_that_stops_paying_sinks_but_is_never_skipped_for_it() -> None:
    frontier = Frontier()
    seeds = [_seed("dry", "https://dry.test/"), _seed("ok", "https://ok.test/")]
    frontier.add_seeds(seeds, NOW)
    for i in range(30):
        frontier._add(f"https://dry.test/{i}", "dry", "dry", 1, 1.0, NOW)
    for i in range(20):
        frontier.mark(frontier.entry(f"https://dry.test/{i}"), DEAD, None, NOW)
    assert frontier.line("dry")["yield"] < 0.05
    assert [entry["host"] for entry in frontier.select(3, seeds, NOW.date())] == ["ok.test", "dry.test", "dry.test"]
    frontier.mark(frontier.take(seeds, NOW.date()), _content(), None, NOW)    # ok.test first
    assert frontier.take(seeds, NOW.date())["host"] == "dry.test"            # then the sunk line, nothing else being left


def test_lines_saved_frozen_load_active_and_save_without_the_old_columns(tmp_path: Path) -> None:
    old = {"line_id": "s", "seed_id": "s", "parent_line": None, "root_url": "https://a.test/", "created_at": NOW, "fetches": 12,
           "content": 0, "since_thaw": 12, "yield": 0.05, "relevance": 0.1, "status": "frozen", "frozen_at": NOW, "inbound": 2}
    frontier = Frontier(lines=[old])
    seeds = [_seed("s", "https://a.test/")]
    frontier._add("https://a.test/1", "s", "s", 1, 1.0, NOW)
    assert frontier.take(seeds, NOW.date())["url"] == "https://a.test/1"
    import pyarrow.parquet as pq
    (local, _), = [f for f in frontier.save(tmp_path) if f[1] == "state/lines.parquet"]
    (row,) = pq.read_table(local).to_pylist()
    assert set(row) == {"line_id", "seed_id", "parent_line", "root_url", "created_at", "fetches", "content", "yield", "relevance", "inbound", "generation",
                        "arm_alpha", "arm_beta", "arm_at"}
    assert row["inbound"] == 2 and row["generation"] == 0
    # Saved before arms: its yield as the mean, its 12 fetches (at most ARM_WINDOW) as the evidence, last fetched when it was created.
    n = min(12.0, frontier_module.ARM_WINDOW)
    assert abs(row["arm_alpha"] - 0.05 * n) < 1e-12 and abs(row["arm_beta"] - 0.95 * n) < 1e-12 and row["arm_at"] == NOW


def _two_lines(yields: Dict[str, float]) -> Frontier:
    """A line per seed, each with its root fetched and a few queued pages, at the given yields."""
    frontier = Frontier()
    frontier.add_seeds([_seed(sid, f"https://{sid}.test/") for sid in yields], NOW)
    for sid, value in yields.items():
        frontier.mark(frontier.entry(f"https://{sid}.test/"), _content(), None, NOW)
        for i in range(3):
            frontier._add(f"https://{sid}.test/{i}", sid, sid, 1, 1.0, NOW)
        frontier.line(sid)["yield"] = value
    return frontier


def test_a_better_line_lifts_another_once_per_run_and_never_lowers_it() -> None:
    frontier = _two_lines({"a": 0.2, "b": 0.6, "c": 0.9})

    def fetch(url: str, links: str) -> None:
        entry, row = frontier.entry(url), _page_row(url, links)
        frontier.mark(entry, row, None, NOW)
        frontier.add_links(entry, row, None, NOW)

    # Into a: a fetched page, a queued one, a new one; and the same again. One lift.
    b_yield = 0.85 * 0.6 + 0.15   # b after the page itself is marked
    fetch("https://b.test/0", "".join(f'<a href="https://a.test/{p}">x</a>' for p in ("", "1", "new", "1")))
    assert frontier.line("a")["yield"] == 0.2 + 0.05 * (b_yield - 0.2)
    assert frontier.line("a")["inbound"] == 1 and frontier.lifts == 1
    # Another page of b into a, in the same run: nothing.
    before = frontier.line("a")["yield"]
    fetch("https://b.test/1", '<a href="https://a.test/2">x</a>')
    assert frontier.line("a")["yield"] == before and frontier.lifts == 1
    # Another line's link into a fetched page alone lifts: the host map knows its line.
    fetch("https://c.test/0", '<a href="https://a.test/">x</a>')
    assert frontier.line("a")["yield"] > before and frontier.lifts == 2 and frontier.lines_lifted == {"a"}
    # From the worse line into a better one: nothing.
    b_now = frontier.line("b")["yield"]
    fetch("https://a.test/2", '<a href="https://b.test/2">x</a>')
    assert frontier.line("b")["yield"] == b_now and frontier.line("b")["inbound"] == 0 and frontier.lifts == 2


def test_a_lift_never_takes_a_line_above_its_own_relevance() -> None:
    frontier = _two_lines({"a": 0.2, "b": 0.9, "c": 0.9})
    frontier.line("a")["relevance"] = 0.3
    b = frontier.entry("https://b.test/")
    frontier.add_links(b, _page_row(b["url"], '<a href="https://a.test/0">x</a>'), None, NOW)
    assert frontier.line("a")["yield"] == 0.2 + 0.05 * (0.3 - 0.2)       # toward its relevance, not b's yield
    frontier.line("a")["yield"] = 0.3
    c = frontier.entry("https://c.test/")
    frontier.add_links(c, _page_row(c["url"], '<a href="https://a.test/0">x</a>'), None, NOW)
    assert frontier.line("a")["yield"] == 0.3 and frontier.line("a")["inbound"] == 1 and frontier.lifts == 1   # at it: nothing


def test_a_lift_into_a_sunk_line_ranks_it_up_for_the_next_take() -> None:
    frontier = _two_lines({"a": 0.1, "c": 0.105, "b": 1.0})
    seeds = [_seed(sid, f"https://{sid}.test/") for sid in ("a", "b", "c")]
    for i in range(3):
        frontier.mark(frontier.entry(f"https://b.test/{i}"), _content(), None, NOW)   # b has nothing left queued
    held = frontier.take(seeds, NOW.date())
    assert held["host"] == "c.test"
    release(frontier, held)
    b = frontier.entry("https://b.test/")
    frontier.add_links(b, _page_row(b["url"], '<a href="https://a.test/0">x</a>'), None, NOW)
    assert frontier.line("a")["yield"] > 0.105 and frontier.take(seeds, NOW.date())["host"] == "a.test"


def _retests(rng_seed: str, takes: int = 500) -> tuple:
    """A strong line on 50 hosts and a sunk one on 200 already-fetched hosts that stay dead; each take fetched at once.
    (take numbers that were re-tests, the hosts of re-tests, the hosts of ordinary takes)."""
    good, sunk = _seed("good", "https://g0.test/"), _seed("sunk", "https://s0.test/")
    frontier = Frontier(hosts=[{"host": f"s{i}.test", "fetches": 1} for i in range(200)], rng_seed=rng_seed)
    frontier.add_seeds([good, sunk], NOW)
    frontier.line("sunk")["yield"] = 0.001
    for i in range(1000):
        frontier._add(f"https://g{i % 50}.test/{i}", "good", "good", 1, 1.0, NOW)
    for i in range(200):
        frontier._add(f"https://s{i}.test/{i}", "sunk", "sunk", 1, 1.0, NOW)
    numbers, retest_hosts, ordinary_hosts = [], [], set()
    for n in range(1, takes + 1):
        entry = frontier.take([good, sunk], NOW.date())
        if entry["url"] in frontier.retests:
            numbers.append(n)
            retest_hosts.append(entry["host"])
        else:
            ordinary_hosts.add(entry["host"])
        frontier.mark(entry, DEAD if entry["seed_id"] == "sunk" else _content(), None, NOW)
    return numbers, retest_hosts, ordinary_hosts


def test_every_fiftieth_take_re_tests_a_group_drawn_at_random() -> None:
    numbers, hosts, ordinary = _retests("2026-11-09T20")
    assert numbers == list(range(50, 501, 50))                              # RETEST_SHARE of takes, no more
    assert _retests("2026-11-09T20")[1] == hosts != _retests("2026-11-09T21")[1]   # the seed fixes the draws
    assert not any(host.startswith("s") for host in ordinary)               # the ranking never reaches the sunk line
    assert any(host.startswith("s") for host in hosts)                      # the re-tests do


def test_lines_and_their_state_survive_a_save_and_load(tmp_path: Path) -> None:
    store = LocalStore(tmp_path / "store")
    frontier = Frontier()
    frontier.add_seeds([_seed("s", "https://a.test/")], NOW)
    root = frontier.entry("https://a.test/")
    row = _page_row("https://a.test/", '<a href="https://b.test/x">b</a>')
    frontier.mark(root, row, None, NOW)
    frontier.add_links(root, row, None, NOW)
    frontier.mark(frontier.entry("https://b.test/x"), _content("https://b.test/x"), None, NOW)
    store.put_many(frontier.save(tmp_path / "w"), "state")
    again = Frontier.load(store, tmp_path / "w2")
    assert again.line("s:b.test")["root_url"] == "https://b.test/x" and again.line("s")["fetches"] == again.line("s:b.test")["fetches"] == 1
    assert again.count("fetched") == 2
    assert again._host_line == {"a.test": "s", "b.test": "s:b.test"}


def test_a_starting_url_is_retried_on_its_own_record_not_its_seeds(tmp_path: Path) -> None:
    seed = Seed(id="s", entity="s", urls=("https://a.test/", "https://a.test/main"))
    frontier = Frontier()
    frontier.add_seeds([seed], NOW)
    first = frontier.entry("https://a.test/")
    row = _page_row("https://a.test/", '<a href="https://b.test/">b</a>')
    frontier.mark(first, row, None, NOW)
    frontier.add_links(first, row, None, NOW)
    frontier.mark(frontier.entry("https://b.test/"), _content(), None, NOW)          # another site's first page: content
    frontier.mark(frontier.entry("https://a.test/main"), DEAD, None, NOW)
    assert frontier.line("s")["content"] == 1 and frontier.line("s:b.test")["content"] == 1   # each line its own pages; the main URL none
    store = LocalStore(tmp_path / "store")
    store.put_many(frontier.save(tmp_path / "w"), "state")
    again = Frontier.load(store, tmp_path / "w2")
    again.add_seeds([seed], NOW)
    assert again.entry("https://a.test/main")["status"] == "queued" and again.entry("https://a.test/")["status"] == "fetched"
    assert again.seed_urls_requeued == 1
    # A URL fetched before the record existed is tried once; served again unchanged, it is left alone after that.
    again.entry("https://a.test/")["stored"] = None
    again.add_seeds([seed], NOW)
    assert again.entry("https://a.test/")["status"] == "queued" and again.seed_urls_requeued == 2
    again.mark(again.entry("https://a.test/"), {**_content(), "outcome": "unchanged"}, None, NOW)
    again.mark(again.entry("https://a.test/main"), {"outcome": "error"}, None, NOW)
    again.add_seeds([seed], NOW)
    assert again.entry("https://a.test/")["status"] == "fetched" and again.entry("https://a.test/main")["status"] == "queued"
    # A blocked page is not served content.
    again.mark(again.entry("https://a.test/main"), {**_content(), "block_marker": "captcha"}, None, NOW)
    again.add_seeds([seed], NOW)
    assert again.entry("https://a.test/main")["status"] == "queued" and again.seed_urls_requeued == 4
    # Nor is a thin page (a maintenance notice), served new or unchanged.
    for outcome in ("stored", "unchanged"):
        again.mark(again.entry("https://a.test/main"), {**_content(), "outcome": outcome, "word_count": 6}, None, NOW)
        again.add_seeds([seed], NOW)
        assert again.entry("https://a.test/main")["status"] == "queued"
    assert again.seed_urls_requeued == 6


class FakeSite:
    def __init__(self, pages: Dict[str, str]) -> None:
        self.pages = pages
        self.fetched: list = []

    async def fetch(self, url: str) -> ScrapeResult:
        self.fetched.append(url)
        if url not in self.pages:
            return ScrapeResult(url, 404, b"<html>Not found</html>", "Not found", 2, "DOM_TRAFILATURA", None, "text/html")
        body = f"<html><body><h1>{url}</h1>{self.pages[url]}<p>{TEXT}</p></body></html>".encode()
        return ScrapeResult(url, 200, body, TEXT, len(TEXT.split()), "DOM_TRAFILATURA", None, "text/html", links=extract_links(body, url))


def test_crawl_follows_links_and_keeps_its_queue(tmp_path: Path) -> None:
    site = FakeSite({
        "https://a.test/": '<a href="/one">one</a> <a href="/two">two</a> <a href="https://b.test/">b</a> <a href="http://[bad">x</a>',
        "https://a.test/one": '<a href="/deep">deep</a>',
        "https://a.test/two": "",
        "https://b.test/": "",
    })
    store = LocalStore(tmp_path / "store")
    seeds = [_seed("a", "https://a.test/"), _seed("dead", "https://dead.test/")]

    def go(run: str, max_fetches: int) -> Dict[str, Any]:
        engine = Engine(store, site, workdir=tmp_path / run, now=lambda: NOW, run_id=run)
        return asyncio.run(crawl(store, engine, seeds, workdir=tmp_path / run, max_fetches=max_fetches, now=lambda: NOW, scope="open", run_share=None))

    first = go("r1", 2)
    assert first["total"] == 2 and first["links_added"] == 3 and first["queued"] == 3   # the broken link is skipped, not fatal
    assert first["skipped"] == {"unparseable_link": 1, "hop_limit": 0, "host_queue_full": 0, "too_large": 0, "host_cooled": 0}
    assert sorted(site.fetched) == ["https://a.test/", "https://dead.test/"]
    assert first["stored_by_seed"] == {"a": 1, "dead": 0} and first["seeds_with_nothing"] == ["dead"]
    assert first["seed_url_problems"] == {"https://dead.test/": "error_page, status 404: http 404"}
    assert first["seed_urls_requeued"] == 0

    second = go("r2", 10)
    assert second["seeds_added"] == 0 and second["stored"] == 3 and second["error_pages"] == 2   # /deep, and the dead seed again
    assert sorted(set(site.fetched[2:]) - {"https://dead.test/"}) == ["https://a.test/deep", "https://a.test/one", "https://a.test/two", "https://b.test/"]
    assert second["queued"] == 0
    assert second["lines_spawned"] == 1 and second["lines_active"] == 3   # b.test became a line
    assert second["seeds_with_nothing"] == ["dead"]            # still reported in a later run
    assert site.fetched.count("https://dead.test/") == 2 and "https://dead.test/" in second["seed_url_problems"]   # and tried again
    assert second["seed_urls_requeued"] == 1

    frontier = Frontier.load(store, tmp_path / "w3")
    # A fetched URL is kept as its key in the seen set (its hops are in its fetch row, below); a starting URL whole.
    assert frontier.entry("https://a.test/deep") is None and frontier._known("https://a.test/deep") and frontier.count("fetched") == 6
    broken = frontier.entry("http://[bad")
    assert broken["status"] == "unparseable" and broken["parent_fetch_id"] and broken["seed_id"] == "a"   # kept with the page it came from

    import pyarrow.parquet as pq
    rows = {row["url_requested"]: row for path in (tmp_path / "store" / "fetches").rglob("*.parquet") for row in pq.read_table(path).to_pylist()}
    deep = rows["https://a.test/deep"]
    assert deep["seed_id"] == "a" and deep["line_id"] == "a" and deep["hops"] == 2
    assert deep["parent_fetch_id"] == rows["https://a.test/one"]["fetch_id"]        # every row says which fetch led to it


def test_a_thin_starting_page_is_reported_and_tried_again_and_a_redirect_to_another_site_is_recorded(tmp_path: Path) -> None:
    class Site:
        fetched: list = []

        async def fetch(self, url: str) -> ScrapeResult:
            self.fetched.append(url)
            if url == "https://down.test/":
                return ScrapeResult(url, 200, b"<html>Down for maintenance</html>", "Down for maintenance", 3, "DOM_TRAFILATURA", None, "text/html", links=([], []))
            final = {"https://old.test/": "https://www.moved.test/home", "https://www.ok.example.com/": "https://ok.example.com/"}.get(url, url)
            body = f"<html><p>{TEXT}</p>{url}</html>".encode()
            return ScrapeResult(final, 200, body, TEXT, len(TEXT.split()), "DOM_TRAFILATURA", None, "text/html", links=([], []))

    site, store = Site(), LocalStore(tmp_path / "store")
    seeds = [_seed("down", "https://down.test/"), _seed("old", "https://old.test/"), _seed("ok", "https://www.ok.example.com/")]

    def go(run: str) -> Dict[str, Any]:
        engine = Engine(store, site, workdir=tmp_path / run, now=lambda: NOW, run_id=run)
        return asyncio.run(crawl(store, engine, seeds, workdir=tmp_path / run, max_fetches=10, now=lambda: NOW, scope="open", run_share=None))

    first = go("r1")
    assert first["seed_url_problems"] == {"https://down.test/": "thin page: 3 words"} and first["seeds_with_nothing"] == ["down"]
    assert first["stored_by_seed"] == {"down": 0, "old": 1, "ok": 1}
    assert first["seed_url_redirects"] == {"https://old.test/": "www.moved.test"}   # a subdomain to its registered domain stays on the site
    second = go("r2")
    assert site.fetched[3:] == ["https://down.test/"] and second["seed_urls_requeued"] == 1
    assert second["seed_url_problems"] == {"https://down.test/": "thin page: 3 words"}


def test_a_new_seed_on_a_page_fetched_under_another_line_reads_it_as_new_once(tmp_path: Path) -> None:
    site = FakeSite({"https://a.test/": '<a href="/p">p</a>', "https://a.test/p": '<a href="/deep">deep</a>', "https://a.test/deep": ""})
    store = LocalStore(tmp_path / "store")

    def go(run: str, seeds: List[Seed]) -> Dict[str, Any]:
        engine = Engine(store, site, workdir=tmp_path / run, now=lambda: NOW, run_id=run)
        return asyncio.run(crawl(store, engine, seeds, workdir=tmp_path / run, max_fetches=10, now=lambda: NOW, scope="open", run_share=None))

    seeds = [_seed("a", "https://a.test/")]
    assert go("r1", seeds)["seed_urls_reread"] == 0 and sorted(site.fetched) == ["https://a.test/", "https://a.test/deep", "https://a.test/p"]
    seeds.append(_seed("n", "https://a.test/p"))   # the page is unchanged since r1: read as new all the same, for its links
    second = go("r2", seeds)
    assert site.fetched[3:] == ["https://a.test/p"] and second["seed_urls_reread"] == 1
    assert second["unchanged"] == 0 and second["stored_by_seed"] == {"a": 0, "n": 1} and second["links_written"] == 1
    third = go("r3", seeds)
    assert len(site.fetched) == 4 and third["seed_urls_reread"] == third["seed_urls_requeued"] == 0


def test_a_sitemap_queues_the_newest_urls_the_queue_has_not_seen_as_ordinary_links(monkeypatch: Any) -> None:
    monkeypatch.setattr(frontier_module, "SITEMAP_MAX_URLS", 3)
    frontier = Frontier()
    frontier.add_seeds([_seed("s", "https://www.a.example.com/"), _seed("t", "https://docs.a.example.com/")], NOW)
    entries = [("https://www.a.example.com/", "2026-11-09"), ("https://www.a.example.com/old", "2025-01-01"),
               ("https://other.example.org/x", "2026-11-09"), ("https://docs.a.example.com/d", "2026-10-01"),
               ("https://www.a.example.com/undated", ""), ("https://new.a.example.com/n", "2026-11-08"),
               ("https://www.a.example.com/newest", "2026-11-09T12:00:00Z")]
    assert frontier.add_sitemap("www.a.example.com", entries, NOW) == 3   # the seed URL is known; other.example.org is off the site
    queued = {url: (e["line_id"], e["hops"], e["base"], e["crossing"]) for url, e in frontier._entries.items() if e["parent_fetch_id"] is None and e["hops"]}
    assert queued == {"https://www.a.example.com/newest": ("s", 1, DEFAULT_LINK_BASE, False),
                      "https://new.a.example.com/n": ("s", 1, DEFAULT_LINK_BASE, False),     # a host with no line: the site's
                      "https://docs.a.example.com/d": ("t", 1, DEFAULT_LINK_BASE, False)}    # a host with its own line: that one
    # Without a seed there, a site is read when its registered domain is steered above 1.
    assert frontier.sitemap_sites([], NOW.date(), NOW) == {}
    frontier.steer({"example.com": 1.5})
    assert frontier.sitemap_sites([], NOW.date(), NOW) == {"docs.a.example.com": "https://docs.a.example.com", "www.a.example.com": "https://www.a.example.com"}


def test_a_crawl_reads_due_sitemaps_once_a_week_and_a_failure_does_not_stop_it(tmp_path: Path) -> None:
    site = FakeSite({"https://a.test/": "", "https://a.test/from-map": "", "https://b.example.com/": "", "https://b.example.com/m": ""})
    store = LocalStore(tmp_path / "store")
    read: List[str] = []

    async def sitemaps(origin: str) -> Any:
        read.append(origin)
        if origin == "https://down.test":
            raise RuntimeError("unreachable")
        return [(origin + ("/from-map" if origin == "https://a.test" else "/m"), "")], 2, 1

    seeds = [_seed("a", "https://a.test/"), _seed("down", "https://down.test/"), _seed("b", "https://b.example.com/")]

    def go(run: str, when: dt.datetime, steer: Optional[Dict[str, float]] = None) -> Dict[str, Any]:
        engine = Engine(store, site, workdir=tmp_path / run, now=lambda: when, run_id=run)
        return asyncio.run(crawl(store, engine, seeds, workdir=tmp_path / run, max_fetches=10, now=lambda: when, scope="open", run_share=None, sitemaps=sitemaps, steer=steer))

    first = go("r1", NOW, steer={"example.com": 0.0})   # a site steered to 0 is not read
    assert sorted(read) == ["https://a.test", "https://down.test"] and "https://a.test/from-map" in site.fetched
    assert (first["sitemap_sites_read"], first["sitemaps_read"], first["sitemap_failures"], first["sitemap_urls_queued"]) == (2, 2, 2, 1)
    assert "https://a.test/from-map" not in first["seed_url_problems"] and first["stored"] == 2
    read.clear()
    second = go("r2", NOW + dt.timedelta(days=6), steer={"example.com": 2.0})   # read last run: not due; b.example.com now due
    assert read == ["https://b.example.com"] and second["sitemap_urls_queued"] == 1
    read.clear()
    third = go("r3", NOW + dt.timedelta(days=7))
    assert sorted(read) == ["https://a.test", "https://down.test"] and third["sitemap_urls_queued"] == 0   # nothing new to queue
    assert Frontier.load(store, tmp_path / "w").sitemap_read["a.test"] == NOW + dt.timedelta(days=7)


def test_watched_pages_are_read_when_due_and_a_changed_one_queues_its_new_links(tmp_path: Path) -> None:
    site = FakeSite({"https://a.test/": "", "https://a.test/notices": '<a href="/n/1">1</a>', "https://a.test/n/1": "", "https://a.test/n/2": ""})
    store = LocalStore(tmp_path / "store")
    watch = [{"id": "notices", "url": "https://a.test/notices", "every_hours": 12.0}, {"id": "gone", "url": "https://a.test/gone", "every_hours": 1.0}]

    def go(run: str, hours: float) -> Dict[str, Any]:
        when = NOW + dt.timedelta(hours=hours)
        engine = Engine(store, site, workdir=tmp_path / run, now=lambda: when, run_id=run)
        site.fetched.clear()
        return asyncio.run(crawl(store, engine, [_seed("a", "https://a.test/")], workdir=tmp_path / run, max_fetches=10, now=lambda: when, scope="open", run_share=None, watch=watch))

    def counts(stats: Dict[str, Any]) -> tuple:
        return tuple(stats[f"watch_{key}"] for key in ("entries", "due", "fetched", "changed", "unchanged", "failed", "links_queued"))

    first = go("r1", 0)
    assert counts(first) == (2, 2, 2, 1, 0, 1, 1) and site.fetched[:2] == ["https://a.test/notices", "https://a.test/gone"]
    assert "https://a.test/n/1" in site.fetched                     # its link joined the queue of the site's line
    rows = [row for path in (tmp_path / "store" / "fetches").rglob("*.parquet") for row in pq.read_table(path).to_pylist()]
    assert {row["url_requested"]: row["line_id"] for row in rows if row["line_id"].startswith("watch:")} == {
        "https://a.test/notices": "watch:notices", "https://a.test/gone": "watch:gone"}
    assert {row["url_requested"]: row["line_id"] for row in rows}["https://a.test/n/1"] == "a"   # fetched as the site's line
    assert counts(go("r2", 6)) == (2, 1, 1, 0, 0, 1, 0)             # read 6 hours ago: not due; the dead one is due hourly
    assert counts(go("r3", 12)) == (2, 2, 2, 0, 1, 1, 0)            # due, and served the same bytes
    site.pages["https://a.test/notices"] = '<a href="/n/1">1</a> <a href="/n/2">2</a>'
    assert counts(go("r4", 24)) == (2, 1, 1, 0, 0, 1, 0)            # unchanged once: its interval grew past 12 hours
    fourth = go("r5", 31)
    assert counts(fourth) == (2, 2, 2, 1, 0, 1, 1) and "https://a.test/n/2" in site.fetched and "https://a.test/n/1" not in site.fetched
    assert fourth["watch_with_history"] == 1 and sum(fourth["watch_intervals"].values()) == 2
    when = (NOW + dt.timedelta(hours=31)).isoformat()
    times = json.loads((tmp_path / "store" / "state" / "watch.json").read_text())
    assert times == {"https://a.test/gone": {"last": when, "seen": None, "reads": 0, "changes": 0, "hours": 0.0},     # failures teach nothing
                     "https://a.test/notices": {"last": when, "seen": when, "reads": 2, "changes": 1, "hours": 31.0}}


def test_a_watched_pages_interval_follows_its_estimated_change_rate() -> None:
    from frontier_crawler.frontier import WATCH_MAX_HOURS, WATCH_MIN_HOURS, revisit_hours
    assert revisit_hours(48.0, 0, 0, 0.0)[0] == pytest.approx(48.0)                     # no history: the nominated interval
    assert revisit_hours(1.0, 0, 0, 0.0)[0] == WATCH_MIN_HOURS                          # clamped
    steady = [revisit_hours(48.0, n, 0, 48.0 * n)[0] for n in (1, 3, 10, 40)]           # never changed: read ever less often
    assert 48 < steady[0] < steady[1] < steady[2] < steady[3] == WATCH_MAX_HOURS
    busy = [revisit_hours(48.0, n, n, 48.0 * n)[0] for n in (1, 3, 10, 40)]             # changed at every read: ever more often
    assert 48 > busy[0] > busy[1] > busy[2] > WATCH_MIN_HOURS and math.isfinite(busy[3])
    half, rate = revisit_hours(48.0, 50, 25, 48.0 * 50)                                 # changed at half the reads: near 48 hours
    assert 40 < half < 56 and rate == pytest.approx(math.log(2) / half)


def test_watch_state_of_the_older_shape_is_read_as_served_and_seen_with_no_history(tmp_path: Path) -> None:
    from frontier_crawler.storage.state import load_watch_times
    store = LocalStore(tmp_path / "store")
    (tmp_path / "store" / "state").mkdir(parents=True)
    (tmp_path / "store" / "state" / "watch.json").write_text(json.dumps({"https://a.test/w": NOW.isoformat()}))
    assert load_watch_times(store, tmp_path / "w") == {"https://a.test/w": {"last": NOW, "seen": NOW, "reads": 0, "changes": 0, "hours": 0.0}}


def test_watched_pages_take_at_most_a_fifth_of_the_fetch_cap_oldest_due_first(tmp_path: Path) -> None:
    site = FakeSite({"https://a.test/": "", **{f"https://a.test/w{i}": "" for i in range(5)}})
    store = LocalStore(tmp_path / "store")
    (tmp_path / "store" / "state").mkdir(parents=True)
    last = {f"https://a.test/w{i}": (NOW - dt.timedelta(hours=10 - i)).isoformat() for i in (1, 2, 3)}   # w1 the oldest; w0 and w4 never
    (tmp_path / "store" / "state" / "watch.json").write_text(json.dumps(last))
    watch = [{"id": f"w{i}", "url": f"https://a.test/w{i}", "every_hours": 1.0} for i in range(5)]
    engine = Engine(store, site, workdir=tmp_path / "r1", now=lambda: NOW, run_id="r1")
    stats = asyncio.run(crawl(store, engine, [_seed("a", "https://a.test/")], workdir=tmp_path / "r1", max_fetches=14, now=lambda: NOW, scope="open", run_share=None, watch=watch))
    assert (stats["watch_due"], stats["watch_fetched"], stats["total"]) == (5, 2, 3)        # floor(14 x 0.2) = 2, and the seed
    assert site.fetched[:2] == ["https://a.test/w0", "https://a.test/w4"]


def test_without_a_watch_file_no_watch_state_is_read_or_written(tmp_path: Path) -> None:
    class Watching(LocalStore):
        def get(self, remote: str, local: Path) -> bool:
            assert remote != "state/watch.json"
            return super().get(remote, local)

    store = Watching(tmp_path / "store")
    engine = Engine(store, FakeSite({"https://a.test/": ""}), workdir=tmp_path / "r1", now=lambda: NOW, run_id="r1")
    stats = asyncio.run(crawl(store, engine, [_seed("a", "https://a.test/")], workdir=tmp_path / "r1", max_fetches=5, now=lambda: NOW, scope="open", run_share=None))
    assert stats["total"] == 1 and stats["watch_entries"] == stats["watch_fetched"] == 0 and not (tmp_path / "store" / "state" / "watch.json").exists()


def test_a_crawl_counts_fetches_by_generation_and_by_page_of_their_host(tmp_path: Path) -> None:
    site = FakeSite({
        "https://a.test/": '<a href="https://b.test/">b</a>',
        "https://b.test/": '<a href="/x">x</a> <a href="https://c.test/">c</a>',
        "https://b.test/x": "",
        "https://c.test/": "",
    })
    store = LocalStore(tmp_path / "store")
    engine = Engine(store, site, workdir=tmp_path / "w", now=lambda: NOW, run_id="r1")
    stats = asyncio.run(crawl(store, engine, [_seed("a", "https://a.test/")], workdir=tmp_path / "w", max_fetches=10, now=lambda: NOW, scope="open", run_share=None))
    # A find counts at the generation it is priced at, its finder's + 1: a.test/ at 0, b.test/ and b.test/x at 1, c.test/ at 2.
    assert stats["fetches_by_generation"] == {"0": 1, "1": 2, "2": 1, "3": 0, "4-7": 0, "8+": 0}
    assert stats["fetches_by_host_page"] == {"1": 3, "2-5": 1, "6-20": 0, "21+": 0}   # b.test/x is its host's second page
    assert stats["fetches_new_domain_share"] == 0                                      # four takes: no new-domain turn yet
    assert (stats["sites_steered"], stats["fetches_steered_down"], stats["fetches_steered_up"], stats["queued_held_by_steer"]) == (0, 0, 0, 0)


def test_a_crawl_honours_site_factors_and_counts_them(tmp_path: Path) -> None:
    site = FakeSite({
        "https://a.test/": '<a href="https://b.test/">b</a> <a href="https://c.test/">c</a> <a href="/x">x</a>',
        "https://a.test/x": "", "https://b.test/": "", "https://c.test/": "",
    })
    store = LocalStore(tmp_path / "store")
    engine = Engine(store, site, workdir=tmp_path / "w", now=lambda: NOW, run_id="r1")
    stats = asyncio.run(crawl(store, engine, [_seed("a", "https://a.test/")], workdir=tmp_path / "w", max_fetches=10, now=lambda: NOW, scope="open", run_share=None,
                              steer={"a.test": 0.5, "b.test": 2.0, "c.test": 0.0, "d.test": 1.0}))
    assert "https://c.test/" not in site.fetched and stats["lines_spawned"] == 1   # b.test only
    assert (stats["sites_steered"], stats["fetches_steered_down"], stats["fetches_steered_up"], stats["queued_held_by_steer"]) == (3, 2, 1, 1)


def test_the_queue_is_uploaded_once_per_run(tmp_path: Path) -> None:
    class CountingStore(LocalStore):
        queue_uploads = 0

        def put_many(self, files: Any, message: str = "") -> None:
            self.queue_uploads += any(remote == "state/queue/manifest.json" for _, remote in files)
            super().put_many(files, message)

    site = FakeSite({"https://a.test/": "".join(f'<a href="/p{i}">p</a>' for i in range(6)), **{f"https://a.test/p{i}": "" for i in range(6)}})
    store = CountingStore(tmp_path / "store")
    engine = Engine(store, site, workdir=tmp_path / "w", now=lambda: NOW, run_id="r1")
    stats = asyncio.run(crawl(store, engine, [_seed("a", "https://a.test/")], workdir=tmp_path / "w", max_fetches=7, now=lambda: NOW, scope="open", run_share=None))
    assert stats["total"] == 7 and store.queue_uploads == 1


def test_a_crawl_records_where_its_time_went(tmp_path: Path) -> None:
    site = FakeSite({"https://a.test/": "".join(f'<a href="/p{i}">p</a>' for i in range(6)), **{f"https://a.test/p{i}": "" for i in range(6)}})
    store = LocalStore(tmp_path / "store")
    engine = Engine(store, site, workdir=tmp_path / "w", now=lambda: NOW, run_id="r1")
    stats = asyncio.run(crawl(store, engine, [_seed("a", "https://a.test/")], workdir=tmp_path / "w", max_fetches=7, now=lambda: NOW, scope="open", run_share=None))
    seconds = stats["seconds"]
    assert set(seconds) == {"load_state", "sitemaps", "take", "fetching", "judge_wait", "final_save", "total"}
    assert all(value >= 0 for value in seconds.values()) and seconds["total"] >= seconds["fetching"]
    assert stats["slot_seconds"]["waiting"] >= 0 and stats["fetch_seconds_by_tier"]["DOM_TRAFILATURA"]["n"] == 7
    assert stats["workers"] == 4 and 1 <= stats["peak_in_flight"] <= 2   # one host: at most MAX_IN_FLIGHT_PER_HOST at once
    assert set(stats["state_bytes"]) >= {"queue", "hosts", "lines", "url_hashes"} and all(stats["state_bytes"].values())


def test_crawl_stops_taking_urls_after_max_minutes(tmp_path: Path) -> None:
    site = FakeSite({"https://a.test/": "".join(f'<a href="/p{i}">p</a>' for i in range(8)), **{f"https://a.test/p{i}": "" for i in range(8)}})
    store = LocalStore(tmp_path / "store")
    engine = Engine(store, site, workdir=tmp_path / "w", now=lambda: NOW, run_id="r1")
    ticks = iter(range(0, 10_000, 60))   # each clock reading is one minute later than the last
    stats = asyncio.run(crawl(store, engine, [_seed("a", "https://a.test/")], workdir=tmp_path / "w", max_fetches=100,
                              max_minutes=2, now=lambda: NOW, scope="open", run_share=None, clock=lambda: float(next(ticks))))
    assert stats["stopped_by"] == "max_minutes" and stats["total"] == 1 and stats["queued"] == 8


def test_example_seed_file_loads_with_unique_ids() -> None:
    seeds = load_seeds(Path(__file__).resolve().parent.parent / "examples" / "config" / "seeds.jsonl")
    assert len({seed.id for seed in seeds}) == len(seeds) >= 2
    assert all(url.startswith("https://") for seed in seeds for url in seed.urls)


def test_a_new_line_starts_one_generation_below_its_parent_and_the_step_lasts() -> None:
    frontier = Frontier()
    frontier.add_seeds([_seed("s", "https://a.test/")], NOW)
    root = frontier.entry("https://a.test/")
    row = _page_row("https://a.test/", "<a href=\"https://b.test/x\">b</a> <a href=\"https://b.test/y\">b2</a> <a href=\"https://b.test/z\">b3</a>")
    frontier.mark(root, row, None, NOW)
    frontier.add_links(root, row, None, NOW)
    frontier.line("s")["yield"] = 0.6
    y = frontier.entry("https://b.test/y")
    frontier.mark(frontier.entry("https://b.test/x"), _content("https://b.test/x"), None, NOW)
    parent_after = frontier.line("s")["yield"]
    child = frontier.line("s:b.test")
    assert parent_after == 0.6 and frontier.line("s")["fetches"] == 1   # the find is not the parent's fetch
    # The child starts at its parent's yield and relevance (1), and its first fetch, the find, is its own.
    assert child["yield"] == 0.85 * 0.6 + 0.15 and child["generation"] == 1 and frontier.line("s")["generation"] == 0
    first = child["yield"]
    frontier.mark(y, _content("https://b.test/y"), None, NOW)
    assert child["yield"] == 0.85 * first + 0.15                    # it moves with its own fetches
    # The step does not wear off: however well the child's own pages pay, its pages rank GENERATION_DECAY below.
    child["yield"] = 1.0
    z = frontier.entry("https://b.test/z")
    held = frontier.priority(z, 1.0)
    child["generation"] = 0
    assert abs(held - frontier.priority(z, 1.0) * GENERATION_DECAY) < 1e-15


def test_a_crossing_is_priced_as_the_line_it_would_become() -> None:
    frontier = Frontier()
    frontier.add_seeds([_seed("s", "https://a.test/")], NOW)
    root = frontier.entry("https://a.test/")
    row = _page_row(root["url"], '<a href="https://b.test/x">x</a> <a href="https://b.test/y">y</a>')
    frontier.mark(root, row, None, NOW)
    frontier.add_links(root, row, None, NOW)
    frontier.line("s").update({"yield": 0.6, "relevance": 0.6})
    y = frontier.entry("https://b.test/y")
    before = frontier.priority(y, 1.0)
    assert abs(before - frontier.priority({**y, "crossing": False}, 1.0) * GENERATION_DECAY) < 1e-15   # one generation down
    frontier.mark(frontier.entry("https://b.test/x"), _content(), None, NOW)   # unread content: counts at relevance 0.6
    child = frontier.line("s:b.test")
    assert y["line_id"] == "s:b.test" and not y["crossing"] and y["hops"] == 1 and child["fetches"] == frontier.line("s")["fetches"] == 1
    # The same yield, generation, hops and line fetches: only the page just fetched from its host lowers it.
    assert abs(child["yield"] - 0.6) < 1e-15
    assert abs(frontier.priority(y, 1.0) - before / (1 + 1 / HOST_HALF) / (1 + 1 / DOMAIN_HALF)) < 1e-12


def test_lines_saved_without_a_generation_get_it_from_their_parent_chain() -> None:
    def line(line_id: str, parent: Optional[str], fetches: int = 3, value: float = 0.5, day: int = 0, **extra: Any) -> Dict[str, Any]:
        return {"line_id": line_id, "seed_id": "s", "parent_line": parent, "created_at": NOW + dt.timedelta(day),
                "fetches": fetches, "yield": value, **extra}

    chain = [line("c0", None)] + [line(f"c{i}", f"c{i - 1}") for i in range(1, 150)]   # past any recursion limit
    lines = chain + [
        line("orphan", "gone"), line("o1", "orphan"),                                  # a missing parent
        line("x", "z"), line("y", "x"), line("z", "y"), line("w", "z"),                 # a loop, and a line hanging off it
        line("k", None, generation=0), line("k1", "k", generation=4), line("k2", "k1"),  # a saved generation is kept
        # Not fetched since spawning (at parent's yield x HOP_DECAY then): they restart at their parent's yield.
        line("s", None, value=0.8, relevance=0.4), line("s:b", "s", fetches=0, value=0.56, day=1, relevance=1.0),
        line("s:c", "s:b", fetches=0, value=0.392, day=2, relevance=1.0),
        line("s:d", "s", value=1.0),
    ]
    frontier = Frontier(lines=lines)
    generation = {line_id: frontier.line(line_id)["generation"] for line_id in frontier._lines}
    assert [generation[f"c{i}"] for i in range(150)] == list(range(150))
    assert generation["orphan"] == 0 and generation["o1"] == 1
    assert sorted(generation[i] for i in "xyz") == [0, 1, 2] and generation["w"] == generation["z"] + 1
    assert generation["k1"] == 4 and generation["k2"] == 5
    assert frontier.line("s:b")["yield"] == frontier.line("s:c")["yield"] == 0.8
    assert frontier.line("s:b")["relevance"] == frontier.line("s:c")["relevance"] == 0.4
    assert frontier.line("s:d")["yield"] == 1.0                 # fetched since it started: its yield is its own
    assert frontier.line("c1")["yield"] == 0.5


class _Answers:
    """Stands in for a JevResult: only nouls() is read."""

    def __init__(self, value: float) -> None:
        self.values = {q.id: value for q in judging.active() if q.type == "noul"}

    def nouls(self) -> Dict[str, float]:
        return self.values


def _readable(row: Dict[str, Any]) -> Dict[str, Any]:
    """The row with text Jev would read."""
    return {**row, "text": TEXT, "word_count": len(TEXT.split())}


def test_what_a_fetch_is_worth_to_its_line() -> None:
    assert fetch_yield(DEAD, None) == 0.0
    assert fetch_yield(_content(), None) is None                             # not something Jev reads
    assert fetch_yield(_content(tier="API"), None) is None
    assert fetch_yield({**_content(), "word_count": 19}, None) == 0.0                 # thin HTML
    assert fetch_yield({**_content(tier="HEADLESS_PLAYWRIGHT"), "word_count": 0}, None) == 0.0
    assert fetch_yield({**_content(tier="PDF"), "word_count": 0}, None) is None       # a scan, read later
    assert fetch_yield(_readable(_content()), None) is None                  # Jev would read it but did not
    answers = _Answers(0.4)
    assert fetch_yield(_readable(_content()), answers) == judging.relevance(answers.nouls())  # type: ignore[arg-type]


def test_a_page_awaiting_judgement_leaves_the_yield_and_one_never_judged_counts_at_the_lines_relevance() -> None:
    frontier = Frontier()
    frontier.add_seeds([_seed("s", "https://a.test/")], NOW)
    line = frontier.line("s")
    line.update({"yield": 0.6, "relevance": 0.8})
    root = frontier.entry("https://a.test/")
    row = _readable(_page_row("https://a.test/", '<a href="https://b.test/x">b</a>'))
    frontier.expect_judgement(row["fetch_id"], "s")
    frontier.mark(root, row, None, NOW)
    frontier.add_links(root, row, None, NOW)
    x = _readable({**_content("https://b.test/x"), "fetch_id": "f-x"})
    frontier.expect_judgement(x["fetch_id"], "s")
    frontier.mark(frontier.entry("https://b.test/x"), x, None, NOW)
    child = frontier.line("s:b.test")
    assert line["yield"] == 0.6 and line["fetches"] == 1 and line["content"] == 1
    assert frontier.spawned == 1 and child["yield"] == 0.6 and child["fetches"] == child["content"] == 1
    frontier.judged(row["fetch_id"], None)                       # no judgement came: the line's relevance stands in
    assert line["yield"] == 0.85 * 0.6 + 0.15 * 0.8 and line["relevance"] == 0.8
    answers = _Answers(0.4)
    judged = judging.relevance(answers.nouls())  # type: ignore[arg-type]
    frontier.judged(x["fetch_id"], answers)  # type: ignore[arg-type]
    # The find's judgement moves the line it started, not the one that found it.
    assert child["relevance"] == 0.85 * 0.8 + 0.15 * judged and child["yield"] == 0.85 * 0.6 + 0.15 * judged
    assert line["relevance"] == 0.8 and line["yield"] == 0.85 * 0.6 + 0.15 * 0.8
    # A page Jev will not read, marked at once, counts the same way.
    frontier._add("https://a.test/n", "s", "s", 1, 1.0, NOW)
    before = line["yield"]
    frontier.mark(frontier.entry("https://a.test/n"), _readable(_content("https://a.test/n")), None, NOW)
    assert line["yield"] == 0.85 * before + 0.15 * line["relevance"]


def test_content_jev_does_not_read_counts_at_the_lines_relevance_and_a_new_line_inherits_it() -> None:
    frontier = Frontier()
    frontier.add_seeds([_seed("s", "https://a.test/")], NOW)
    line = frontier.line("s")
    line.update({"yield": 0.6, "relevance": 0.3})
    for i, row in enumerate((_content(tier="API"), {**_content(tier="PDF"), "word_count": 0}, _content())):  # data, a scan, unsampled
        frontier._add(f"https://a.test/{i}", "s", "s", 1, 1.0, NOW)
        before = line["yield"]
        frontier.mark(frontier.entry(f"https://a.test/{i}"), row, None, NOW)
        assert line["yield"] == 0.85 * before + 0.15 * 0.3 and line["relevance"] == 0.3
    # An HTML page with almost no text (an outage notice, an empty shell) is not content: it counts as a dead link does.
    frontier._add("https://a.test/thin", "s", "s", 1, 1.0, NOW)
    before = line["yield"]
    frontier.mark(frontier.entry("https://a.test/thin"), {**_content(), "word_count": 5}, None, NOW)
    assert line["yield"] == 0.85 * before and line["content"] == 3
    root = frontier.entry("https://a.test/")
    row = _page_row("https://a.test/", '<a href="https://b.test/">b</a>')
    frontier.mark(root, row, None, NOW)
    frontier.add_links(root, row, None, NOW)
    frontier.mark(frontier.entry("https://b.test/"), _content(), None, NOW)
    assert frontier.line("s:b.test")["relevance"] == 0.3 and line["relevance"] == 0.3   # a seed line started at 1


def test_lines_saved_without_a_relevance_start_it_at_their_yield_and_new_lines_at_one() -> None:
    lines = [{"line_id": "s", "seed_id": "s", "parent_line": None, "created_at": NOW, "since_thaw": 5, "yield": 0.4, "status": "active"}]
    frontier = Frontier(lines=lines)
    frontier.add_seeds([_seed("t", "https://t.test/")], NOW)
    assert frontier.line("s")["relevance"] == 0.4 and frontier.line("t")["relevance"] == 1.0


class _Nouls:
    def __init__(self, **values: float) -> None:
        self.values = values

    def nouls(self) -> Dict[str, float]:
        return self.values


def test_under_sampling_a_line_settles_near_its_live_share_times_its_relevance() -> None:
    """A line of which a share of pages is dead and the rest worth r, with one live page in ten judged: its yield must
    settle near (1 - dead share) x r, not be dragged toward the zeros as when unjudged pages were left out."""
    rng = random.Random(5)
    answers = _Nouls(has_specifics=0.8, junk_page=0.1)
    r = judging.relevance(answers.nouls())
    assert r is not None and abs(r - 0.72) < 1e-9
    frontier = Frontier()
    frontier.add_seeds([_seed("s", "https://a.test/")], NOW)
    line = frontier.line("s")
    seen = []
    for i in range(3000):
        url = f"https://a.test/{i}"
        frontier._add(url, "s", "s", 1, 1.0, NOW)
        if rng.random() < 0.3:
            frontier.mark(frontier.entry(url), DEAD, None, NOW)
        else:
            row = _readable({**_content(url), "fetch_id": url})
            if rng.random() < 0.1:
                frontier.expect_judgement(url, "s")
                frontier.mark(frontier.entry(url), row, None, NOW)
                frontier.judged(url, answers)  # type: ignore[arg-type]
            else:
                frontier.mark(frontier.entry(url), row, None, NOW)
        seen.append(line["yield"])
    settled = sum(seen[1000:]) / len(seen[1000:])
    assert abs(settled - 0.7 * 0.72) < 0.03


# ---------------------------------------------------------------- the ranked queue against scoring every entry

# select() as it was before the queue was grouped, kept as the reference the grouped version must match. Changed since
# only where the rules changed: crossings are not held against their line, and the reserve is per registered domain.
def reference_select(self, n: int, seeds: Sequence[Seed], today: dt.date) -> List[Dict[str, Any]]:
    """Up to n queued entries for the next round, from active lines, spread across hosts and lines."""
    weights = {seed.id: seed.weight for seed in seeds if seed.active(today)}
    queued = [
        entry for entry in self._entries.values()
        if entry["status"] == "queued" and entry["seed_id"] in weights
        and entry["host"] not in self.cooled   # hosts that served nothing COOL_AFTER times in a row in this run
        and self.factor(entry["host"]) > 0
    ]
    weight = lambda e: weights[e["seed_id"]] * self.factor(e["host"])   # the seed weight x the site factor
    if n <= 0 or not queued:
        return []
    host_cap = max(2, math.ceil(n * HOST_ROUND_SHARE))
    picked: List[Dict[str, Any]] = []
    taken: set = set()
    in_host: Dict[str, int] = {}
    in_line: Dict[str, int] = {}

    def take(entry: Dict[str, Any]) -> None:
        picked.append(entry)
        taken.add(entry["url"])
        in_host[entry["host"]] = in_host.get(entry["host"], 0) + 1
        if not entry.get("crossing"):   # a crossing's fetch will not count toward the line that found it
            in_line[entry["line_id"]] = in_line.get(entry["line_id"], 0) + 1

    # First, the share kept for registered domains never fetched: the best entry of each, best domains first.
    best_new: Dict[str, Dict[str, Any]] = {}
    for entry in queued:
        if _domain_fetches(self, entry["host"]) == 0:
            current = best_new.get(registered_domain(entry["host"]))
            if current is None or self.priority(entry, weight(entry)) > self.priority(current, weight(current)):
                best_new[registered_domain(entry["host"])] = entry
    reserve = math.ceil(n * NEW_DOMAIN_SHARE)
    ranked = sorted(best_new.values(), key=lambda e: (-self.priority(e, weight(e)), e["url"]))
    for entry in ranked[:reserve]:
        take(entry)

    # Then the rest by priority. Each pick lowers the priority of what shares its host or line,
    # so the heap is re-scored lazily: an entry is taken only if its fresh score still leads.
    def score(entry: Dict[str, Any]) -> float:
        return self.priority(entry, weight(entry), in_host.get(entry["host"], 0), in_line.get(entry["line_id"], 0))

    heap = [(-score(entry), entry["url"]) for entry in queued if entry["url"] not in taken]
    heapq.heapify(heap)
    while heap and len(picked) < n:
        stale, url = heapq.heappop(heap)
        entry = self._entries[url]
        if in_host.get(entry["host"], 0) >= host_cap:
            continue
        fresh = -score(entry)
        if heap and fresh > heap[0][0]:
            heapq.heappush(heap, (fresh, url))
            continue
        take(entry)
    return picked


def _domain_fetches(frontier: Frontier, host: str) -> int:
    """Fetches from every host of host's registered domain, summed from the hosts table."""
    return sum(c["fetches"] for h, c in frontier._hosts.items() if registered_domain(h) == registered_domain(host))


def reference_bests(frontier: Frontier, seeds: Sequence[Seed], today: dt.date) -> List[tuple]:
    """((-priority, url), entry) of the best waiting entry of each group take() may hand out, by scoring every entry."""
    weights = {seed.id: seed.weight for seed in seeds if seed.active(today)}
    out_host = Counter(host for host, _ in frontier._in_flight.values())
    out_line = Counter(line for _, line in frontier._in_flight.values())
    best: Dict[tuple, tuple] = {}
    for e in frontier._entries.values():
        if (e["status"] == "queued" and e["url"] not in frontier._in_flight and e["seed_id"] in weights
                and out_host[e["host"]] < MAX_IN_FLIGHT_PER_HOST and e["host"] not in frontier.cooled and frontier.factor(e["host"]) > 0):
            rank = (-frontier.priority(e, weights[e["seed_id"]] * frontier.factor(e["host"]), out_host[e["host"]], out_line[e["line_id"]]), e["url"])
            group = (e["line_id"], e["host"], e["seed_id"])
            if group not in best or rank < best[group][0]:
                best[group] = (rank, e)
    return list(best.values())


def reference_take(frontier: Frontier, seeds: Sequence[Seed], today: dt.date, new_turn: bool) -> Optional[Dict[str, Any]]:
    """take() by scoring every waiting entry: the best of the groups' bests."""
    bests = reference_bests(frontier, seeds, today)
    if new_turn:
        bests = [b for b in bests if _domain_fetches(frontier, b[1]["host"]) == 0] or bests
    return min(bests, key=lambda b: b[0], default=(None, None))[1]


def _random_frontier(rng: random.Random) -> tuple:
    """A loaded queue with few distinct values, so equal priorities are common: hosts with and without fetches, several
    hosts sharing a registered domain, crossing entries, lines saved frozen by the old code (loaded active), inactive and
    removed seeds, weights."""
    today = NOW.date()
    seeds = [
        Seed(id=f"s{i}", entity=f"s{i}", urls=(f"https://h{i}.test/",), weight=rng.choice([1.0, 1.0, 2.5, 0.4, 0.0]),
             until=rng.choice([None, None, today, today - dt.timedelta(days=1)]))
        for i in range(rng.randint(1, 4))
    ]
    seed_ids = [seed.id for seed in seeds] + ["gone"]   # a seed since removed from the config keeps its queue

    def line(line_id: str, seed_id: str, parent: Optional[str]) -> Dict[str, Any]:
        return {
            "line_id": line_id, "seed_id": seed_id, "parent_line": parent, "root_url": "", "created_at": NOW,
            "fetches": rng.choice([0, 0, 1, 2, 3, 25, 100, rng.randint(0, 300)]), "content": rng.choice([0, 1, 5]),
            "since_thaw": rng.choice([0, 3, 12]), "yield": rng.choice([1.0, 0.6, 0.5, 0.3, 0.05, rng.random()]),
            "status": "frozen" if rng.random() < 0.15 else "active", "frozen_at": None, "inbound": rng.choice([0, 1, 2]),
        }

    lines = [line(sid, sid, None) for sid in seed_ids]
    for i in range(rng.randint(0, 8)):   # chains of lines, so generations differ: from the parent chain, saved, or orphaned
        parent = rng.choice(lines)
        lines.append(line(f"{parent['seed_id']}:x{i}", parent["seed_id"], rng.choice([parent["line_id"]] * 4 + ["gone"])))
        if rng.random() < 0.3:
            lines[-1]["generation"] = rng.randint(0, 9)
    # .test is no public suffix, so each such host is its own domain; the others share example.com, .org or .net.
    hosts = [f"h{i}.test" if rng.random() < 0.4 else f"h{i}.example.{rng.choice(['com', 'org', 'net'])}" for i in range(rng.randint(1, 60))]
    if rng.random() < 0.5:
        hosts.append("example.com")   # the registered domain itself, as a host
    host_rows = [
        {"host": host, "fetches": rng.choice([0, 1, 1, 2, 5, 25]), "content": 0, "heavy": 0, "refused": 0, "errors": 0, "error_pages": 0}
        for host in hosts if rng.random() < 0.5
    ]
    entries = []
    for k in range(rng.choice([0, 1, 5, 40, 300, rng.randint(0, 3000)])):
        home = rng.choice(lines)
        host = rng.choice(hosts)
        entries.append({
            "url": f"https://{host}/{k}", "host": host, "seed_id": home["seed_id"] if rng.random() < 0.9 else rng.choice(seed_ids),
            "line_id": home["line_id"], "crossing": rng.random() < 0.3, "hops": rng.randint(0, 6), "parent_fetch_id": "p",
            "anchor": None, "base": rng.choice([0.3, 0.3, 0.49, 0.5, 0.7, 1.0, 0.05, rng.random()]),   # 0.49 at hop 0 and 1.0 at hop 2 differ by one ulp
            "status": rng.choices(["queued", "fetched", "failed", "alias"], [85, 8, 4, 3])[0], "discovered_at": NOW, "fetched_at": None,
        })
    rng.shuffle(entries)   # queued order differs from url order
    frontier = Frontier(entries, host_rows, lines, rng_seed=rng.random())
    if rng.random() < 0.5:   # site factors on some domains, 0 included; the other half runs without, as before they existed
        domains = sorted({registered_domain(host) for host in hosts})
        frontier.steer({d: rng.choice([0.0, 0.5, 1.0, 2.0, rng.random()]) for d in rng.sample(domains, rng.randint(1, len(domains)))})
    return frontier, seeds


def _churn(frontier: Frontier, seeds: List[Seed], rng: random.Random, later: Optional[list] = None) -> None:
    """Fetches of every kind: pages with links (new, known, into other lines, so lifting them), re-test takes,
    crossing finds that spawn lines, dead runs that sink a line, errors, redirects, and seeds that have stored nothing
    being queued again. With `later`, also judgements in two phases, some arriving in a later call, and link scores
    changed directly."""
    if later is not None:
        for fetch_id, answers in [later.pop(rng.randrange(len(later))) for _ in range(rng.randint(0, len(later)))]:
            frontier.judged(fetch_id, answers)
        queued = [e for e in frontier._entries.values() if e["status"] == "queued"]
        for entry in rng.sample(queued, min(3, len(queued))):
            frontier.rebase(entry, rng.choice([0.05, 0.3, 0.49, 1.0, entry["base"]]))
    for _ in range(rng.randint(1, 6)):
        waiting = [e for e in frontier._entries.values() if e["status"] == "queued" and e["url"] not in frontier._in_flight]
        if not waiting:
            return
        entry = rng.choice(waiting)
        kind = rng.random()
        if kind < 0.1:   # the next take is a re-test turn; what it takes is fetched as a page with links
            frontier._takes = round(1 / RETEST_SHARE) - 1
            entry = frontier.take(seeds, NOW.date())
            if entry is None:
                return
            kind = 0.0
        if kind < 0.3:
            known = rng.sample(list(frontier._entries), min(4, len(frontier._entries)))
            others = [e["url"] for e in waiting if e["line_id"] != entry["line_id"]]
            hosts = [e["host"] for e in waiting]
            targets = known + rng.sample(others, min(3, len(others))) + [f"https://{rng.choice(hosts)}/n{rng.getrandbits(24)}" for _ in range(3)]
            targets += [f"https://new{rng.getrandbits(16)}.test/" for _ in range(2)] + [f"https://n{rng.getrandbits(16)}.example.org/"]
            row = _page_row(entry["url"], "".join(f'<a href="{url}">x</a>' for url in targets))
            answers = rng.choice([None, _Answers(rng.choice([0.1, 0.5, 0.9]))])
            if answers is not None:
                row = _readable(row)
            if answers is not None and later is not None and rng.random() < 0.6:
                frontier.expect_judgement(row["fetch_id"], entry["line_id"])
                frontier.mark(entry, row, None, NOW)
                frontier.add_links(entry, row, None, NOW)
                later.append((row["fetch_id"], answers))
                continue
            frontier.mark(entry, row, answers, NOW)  # type: ignore[arg-type]
            frontier.add_links(entry, row, answers, NOW)  # type: ignore[arg-type]
        elif kind < 0.5:
            crossing = [e for e in waiting if e.get("crossing")] or [entry]
            frontier.mark(rng.choice(crossing), _content(), None, NOW)
        elif kind < 0.7:
            dry = [e for e in waiting if e["line_id"] == entry["line_id"]]
            for other in dry[:12]:
                frontier.mark(other, DEAD, None, NOW)
        elif kind < 0.8:
            frontier.mark(entry, {"outcome": "error"}, None, NOW)
        elif kind < 0.9:
            frontier.mark(entry, _content(f"https://{entry['host']}/moved{rng.getrandbits(24)}"), None, NOW)
        else:
            frontier.add_seeds(seeds, NOW)


def _check_counts(frontier: Frontier) -> None:
    statuses = Counter(e["status"] for e in frontier._entries.values())
    for status in ("queued", "fetched", "failed", "alias", "unparseable"):
        assert frontier.count(status) == statuses[status]
    domains: Counter = Counter()
    for host, counts in frontier._hosts.items():
        domains[registered_domain(host)] += counts["fetches"]
    assert +frontier._domain_fetches == +domains
    filled = [g for g in frontier._groups.values() if g.members]
    assert sorted(map(id, frontier._filled)) == sorted(map(id, filled)) and all(frontier._filled[g.slot] is g for g in filled)


def test_select_picks_exactly_what_scoring_every_entry_picked() -> None:
    rng = random.Random(20261111)
    today = NOW.date()
    for case in range(60):
        frontier, seeds = _random_frontier(rng)
        later: list = []
        for step in range(8):
            now_seeds = seeds
            if rng.random() < 0.2:   # the config changes between rounds: a seed reweighted or dropped
                now_seeds = [dataclasses.replace(seed, weight=rng.choice([seed.weight, 0.7, 3.0])) for seed in seeds][: rng.randint(1, len(seeds))]
            for n in (0, 1, 4, 10, 50):
                expected = [e["url"] for e in reference_select(frontier, n, now_seeds, today)]
                assert [e["url"] for e in frontier.select(n, now_seeds, today)] == expected, (case, step, n)
            _check_counts(frontier)
            _churn(frontier, seeds, rng, later if case % 2 else None)


def test_take_hands_out_what_scoring_every_entry_would() -> None:
    rng = random.Random(7)
    today = NOW.date()
    for case in range(40):
        frontier, seeds = _random_frontier(rng)
        later: list = []
        out: List[Dict[str, Any]] = []
        for step in range(60):
            roll = rng.random()
            if roll < 0.55:
                expected = reference_take(frontier, seeds, today, (frontier._takes + 1) % round(1 / NEW_DOMAIN_SHARE) == 0)
                drawn = [b[1] for b in reference_bests(frontier, seeds, today)]
                retest = (frontier._takes + 1) % round(1 / RETEST_SHARE) == 0
                taken = frontier.take(seeds, today)
                # A re-test turn takes the best entry of any group it may draw, or falls back to the ranked take.
                assert taken is expected or (retest and any(taken is e for e in drawn)), (case, step)
                if taken is not None:
                    out.append(taken)
            elif out and roll < 0.8:
                frontier.mark(out.pop(rng.randrange(len(out))), rng.choice([_content(), DEAD, {"outcome": "error"}]), None, NOW)
            elif out and roll < 0.9:
                release(frontier, out.pop(rng.randrange(len(out))))
            else:
                _churn(frontier, seeds, rng, later if case % 2 else None)
        _check_counts(frontier)


def test_take_holds_entries_in_flight_until_mark_or_release() -> None:
    frontier = Frontier()
    seeds = [_seed("a", "https://a.test/"), _seed("b", "https://b.test/")]
    frontier.add_seeds(seeds, NOW)
    for i in range(3):
        frontier._add(f"https://a.test/{i}", "a", "a", 0, 1.0, NOW)
    frontier.line("b")["yield"] = 0.1
    first, second = frontier.take(seeds, NOW.date()), frontier.take(seeds, NOW.date())
    assert {first["host"], second["host"]} == {"a.test"} and first is not second
    third = frontier.take(seeds, NOW.date())
    assert third["host"] == "b.test"                            # a.test has MAX_IN_FLIGHT_PER_HOST out
    assert frontier.take(seeds, NOW.date()) is None             # everything else is a.test, which is full
    release(frontier, second)
    assert frontier.take(seeds, NOW.date()) is second           # put back, it is the best again
    frontier.mark(first, _content(), None, NOW)
    assert frontier.take(seeds, NOW.date())["host"] == "a.test" and frontier.count("queued") == 4   # out, not yet fetched


def test_a_line_whose_yield_rises_is_ranked_up_for_the_next_take() -> None:
    frontier = Frontier()
    seeds = [_seed("a", "https://a.test/"), _seed("b", "https://b.test/")]
    frontier.add_seeds(seeds, NOW)
    for sid in ("a", "b"):
        for i in range(3):
            frontier._add(f"https://{sid}.test/{i}", sid, sid, 1, 1.0, NOW)
    frontier.line("a")["yield"] = 0.3
    frontier.line("b")["yield"] = 0.32
    held = frontier.take(seeds, NOW.date())
    assert held["host"] == "b.test"
    release(frontier, held)
    frontier.mark(frontier.entry("https://a.test/0"), _content(), None, NOW)   # a's yield rises to 0.405
    assert frontier.take(seeds, NOW.date())["host"] == "a.test"


def test_an_entry_that_rounds_to_its_groups_best_score_is_ranked_by_url() -> None:
    # Base 0.49 at hop 0 and base 1.0 at hop 2 differ by one ulp, and at yield 0.16 round to one priority: the url decides.
    lines = [
        {"line_id": sid, "seed_id": sid, "parent_line": None, "created_at": NOW, "fetches": 0, "since_thaw": 5, "yield": 0.16, "status": "active"}
        for sid in ("s", "t")
    ]
    frontier = Frontier(hosts=[{"host": "b.test", "fetches": 1}], lines=lines)
    seeds = [_seed("s", "https://b.test/"), _seed("t", "https://b.test/")]
    frontier._add("https://b.test/z", "s", "s", 0, 0.49, NOW)
    frontier._add("https://b.test/m", "t", "t", 0, 0.49, NOW)
    assert [e["url"] for e in frontier.select(1, seeds, NOW.date())] == ["https://b.test/m"]
    frontier._add("https://b.test/a", "s", "s", 2, 1.0, NOW)   # joins z's group behind it
    assert [e["url"] for e in frontier.select(1, seeds, NOW.date())] == ["https://b.test/a"]
    assert [e["url"] for e in reference_select(frontier, 3, seeds, NOW.date())] == [e["url"] for e in frontier.select(3, seeds, NOW.date())]


# ---------------------------------------------------------------- two phases: fetched now, judged later

def test_judging_in_two_phases_ends_where_one_call_did() -> None:
    """A scripted crawl of one line, each page judged once its fetch is recorded: the same yields and link scores."""
    pages = [(f"https://a.test/{i}", "".join(f'<a href="https://a.test/{i}/{k}">x</a>' for k in range(3)), 0.2 + 0.15 * i) for i in range(5)]
    frontiers = []
    for two_phase in (False, True):
        frontier = Frontier()
        frontier.add_seeds([_seed("s", "https://a.test/")], NOW)
        for url, _, _ in pages:
            frontier._add(url, "s", "s", 1, 1.0, NOW)
        for url, links, value in pages:
            entry, row, answers = frontier.entry(url), _readable(_page_row(url, links)), _Answers(value)
            if two_phase:
                frontier.expect_judgement(row["fetch_id"], entry["line_id"])
                frontier.mark(entry, row, None, NOW)
                frontier.add_links(entry, row, None, NOW)
                assert {frontier.entry(f"{url}/{k}")["base"] for k in range(3)} == {0.3}   # the default until judged
                frontier.judged(row["fetch_id"], answers)  # type: ignore[arg-type]
            else:
                frontier.mark(entry, row, answers, NOW)  # type: ignore[arg-type]
                frontier.add_links(entry, row, answers, NOW)  # type: ignore[arg-type]
        frontiers.append(frontier)
    old, new = frontiers
    assert old._lines == new._lines and old._judging == new._judging == {}
    assert {u: (e["base"], e["status"]) for u, e in old._entries.items()} == {u: (e["base"], e["status"]) for u, e in new._entries.items()}
    assert [e["url"] for e in old.select(10, [_seed("s", "https://a.test/")], NOW.date())] == [
        e["url"] for e in new.select(10, [_seed("s", "https://a.test/")], NOW.date())]


def test_a_judgement_after_its_links_were_fetched_is_harmless() -> None:
    frontier = Frontier()
    seeds = [_seed("s", "https://a.test/")]
    frontier.add_seeds(seeds, NOW)
    root = frontier.take(seeds, NOW.date())
    row = _readable(_page_row("https://a.test/", '<a href="/x">x</a> <a href="/y">y</a>'))
    frontier.expect_judgement(row["fetch_id"], "s")
    frontier.mark(root, row, None, NOW)
    assert frontier.add_links(root, row, None, NOW) == 2
    x = frontier.take(seeds, NOW.date())
    frontier.mark(x, _content(x["url"]), None, NOW)
    y = frontier.take(seeds, NOW.date())                          # out, not yet fetched
    frontier.judged(row["fetch_id"], _Answers(0.9))  # type: ignore[arg-type]
    assert x["base"] == 0.3 and x["status"] == "fetched"          # already fetched: left as it was
    assert y["base"] != 0.3                                       # in flight: the new score goes back with it
    release(frontier, y)
    assert frontier.take(seeds, NOW.date()) is y and frontier.count("queued") == 1
    frontier.judged(row["fetch_id"], _Answers(0.1))  # type: ignore[arg-type]   # a second answer for it is ignored
    assert y["base"] != link_base(_Answers(0.1))  # type: ignore[arg-type]


def _timed_out(url: str = "") -> Dict[str, Any]:
    return {"outcome": "error", "http_status": 0, "url_final": url, "timed_out": True}


def test_a_timed_out_page_is_retried_once_through_its_own_lane(tmp_path: Path) -> None:
    frontier = Frontier()
    seeds = [_seed("s", "https://a.test/")]
    frontier.add_seeds(seeds, NOW)
    for i in range(4):
        frontier._add(f"https://h{i}.test/", "s", "s", 1, 1.0, NOW)
    first = [frontier.take(seeds, NOW.date()) for _ in range(5)]
    for entry in first[:3]:
        frontier.mark(entry, _timed_out(), None, NOW)
    for entry in first[3:]:
        frontier.mark(entry, _content(), None, NOW)
    assert frontier.count("retry") == 3 and frontier.count("queued") == 0
    frontier._add("https://h9.test/", "s", "s", 1, 1.0, NOW)
    retries = [frontier.take(seeds, NOW.date()) for _ in range(3)]
    # At most MAX_RETRY_IN_FLIGHT at once while there is other work; with none left, the rest too.
    assert [e["status"] for e in retries] == ["retry", "retry", "queued"]
    assert frontier.take(seeds, NOW.date())["url"] == first[2]["url"]
    release(frontier, frontier.entry(first[2]["url"]))
    frontier.mark(retries[2], _content(), None, NOW)
    frontier.mark(retries[0], _timed_out(), None, NOW)                  # a second timeout fails it
    frontier.mark(retries[1], _content(), None, NOW)                    # this one recovered
    assert retries[0]["status"] == "failed" and retries[1]["status"] == "fetched"
    store = LocalStore(tmp_path / "store")
    store.put_many(frontier.save(tmp_path / "w"), "state")
    again = Frontier.load(store, tmp_path / "w2")                       # the one left waiting is kept for the next run
    assert again.count("retry") == 1 and again.expire_retries(NOW + dt.timedelta(days=1)) == 0
    left = again.take(seeds, NOW.date())
    assert left["status"] == "retry" and left["url"] == first[2]["url"]
    release(again, left)
    assert again.take(seeds, NOW.date()) is left


def test_a_retry_that_waits_too_long_is_failed() -> None:
    frontier = Frontier()
    seeds = [_seed("s", "https://a.test/")]
    frontier.add_seeds(seeds, NOW)
    for i, age in enumerate((3, 1)):
        frontier._add(f"https://h{i}.test/", "s", "s", 1, 1.0, NOW)
        frontier.mark(frontier.entry(f"https://h{i}.test/"), _timed_out(), None, NOW - dt.timedelta(days=age))
    assert frontier.expire_retries(NOW) == 1 and frontier.count("retry") == 1 and frontier.count("failed") == 1
    assert frontier.entry("https://h0.test/")["status"] == "failed"
    assert frontier.take_retry(seeds, NOW.date())["url"] == "https://h1.test/" and frontier.take_retry(seeds, NOW.date()) is None


def test_a_host_that_serves_nothing_three_times_in_a_row_is_left_alone_for_the_run() -> None:
    frontier = Frontier()
    seeds = [_seed("s", "https://a.test/")]
    frontier.add_seeds(seeds, NOW)
    for i in range(6):
        frontier._add(f"https://a.test/{i}", "s", "s", 1, 1.0, NOW)
    for row in ({"outcome": "error"}, {"outcome": "error"}, _content(), {"outcome": "error"}, _timed_out()):
        frontier.mark(frontier.take(seeds, NOW.date()), row, None, NOW)
    assert frontier.cooled == set()                                   # a success in between clears the count
    frontier.mark(frontier.take(seeds, NOW.date()), {"outcome": "error"}, None, NOW)
    frontier._add("https://b.test/", "s", "s", 1, 0.01, NOW)
    assert frontier.cooled == {"a.test"} and frontier.count("queued") == 3   # left queued, not failed (the sixth take was the retry)
    b = frontier.take(seeds, NOW.date())
    assert b["host"] == "b.test" and frontier.take(seeds, NOW.date()) is None
    frontier.mark(b, _content(), None, NOW)
    assert frontier.select(5, seeds, NOW.date()) == []
    queued, top = frontier.by_seed(seeds, NOW.date())
    assert queued == {"s": 2} and top == {}                           # a.test entries queued, none takeable now


# ------------------------------------------------------------ per-seed bounds: scope fence, patterns, allowance, run share

FENCED = '<a href="/x">x</a> <a href="https://docs.example.com/d">d</a> <a href="https://www.example.org/y">y</a> <a href="https://example.net/z">z</a>'


def _fenced_page(scope: Optional[str], **kwargs: Any) -> tuple:
    """A seed on example.com with example.org among its sites, whose first page links to both, and to example.net."""
    frontier = Frontier()
    seeds = [_seed("s", "https://www.example.com/", sites=("www.example.org",), **kwargs)]
    if scope is not None:
        frontier.bound(seeds, scope)
    frontier.add_seeds(seeds, NOW)
    root = frontier.take(seeds, NOW.date())
    row = _page_row(root["url"], FENCED)
    frontier.mark(root, row, None, NOW)
    frontier.add_links(root, row, None, NOW)
    return frontier, seeds


def _queued(frontier: Frontier) -> Dict[str, tuple]:
    return {e["url"]: (e["line_id"], e["hops"], e["crossing"], e["base"]) for e in frontier._entries.values() if e["status"] == "queued"}


def test_scope_source_queues_only_a_seeds_own_sites_and_open_queues_as_before() -> None:
    today, _ = _fenced_page(None)
    opened, _ = _fenced_page("open")
    assert _queued(opened) == _queued(today) and opened.links_out_of_scope == 0   # open: today's queueing, entry for entry
    assert "https://example.net/z" in _queued(today)
    fenced, seeds = _fenced_page("source")
    assert set(_queued(fenced)) == {"https://www.example.com/x", "https://docs.example.com/d", "https://www.example.org/y"}
    assert fenced.links_out_of_scope == 1 and not fenced._known("https://example.net/z")   # not queued, not even seen
    assert fenced.entry("https://www.example.org/y")["crossing"]   # a site among its own still becomes a line when it pays
    # Entries queued before the fence (an open run) stay queued and are not taken; open takes them again.
    opened.bound(seeds, "source")
    taken = [entry["url"] for entry in iter(lambda: opened.take(seeds, NOW.date()), None)]
    assert "https://example.net/z" not in taken and opened.entry("https://example.net/z")["status"] == "queued"
    opened.bound(seeds, "open")
    assert opened.take(seeds, NOW.date())["url"] == "https://example.net/z"


def test_the_fence_holds_sitemaps_too() -> None:
    frontier, seeds = _fenced_page("open")
    net = frontier.take(seeds, NOW.date())
    while net["url"] != "https://example.net/z":
        frontier.mark(net, _content(), None, NOW)
        net = frontier.take(seeds, NOW.date())
    frontier.mark(net, _content(), None, NOW)   # example.net becomes a line of seed s
    frontier.steer({"example.net": 2.0})
    assert "example.net" in frontier.sitemap_sites(seeds, NOW.date(), NOW)
    frontier.bound(seeds, "source")
    assert "example.net" not in frontier.sitemap_sites(seeds, NOW.date(), NOW)
    assert frontier.add_sitemap("example.net", [("https://example.net/m", "")], NOW) == 0 and frontier.links_out_of_scope == 1
    assert frontier.add_sitemap("www.example.com", [("https://www.example.com/m", "")], NOW) == 1


def test_seed_patterns_admit_what_matches_an_allow_and_no_deny_and_bad_ones_are_counted(tmp_path: Path) -> None:
    path = tmp_path / "seeds.jsonl"
    path.write_text(json.dumps({"id": "s", "entity": "s", "urls": ["https://www.example.com/"], "allow": ["/(x|d)$", "("],
                                "deny": ["docs\\.", 7], "sites": ["example.org"], "allowance": 10}) + "\n")
    (seed,) = load_seeds(path)
    assert seed.patterns_ignored == 2 and seed.allowance == 10 and seed.domains() == {"example.com", "example.org"}
    frontier = Frontier()
    frontier.bound([seed], "open")
    frontier.add_seeds([seed], NOW)   # its own starting URL matches no allow pattern and is queued all the same
    root = frontier.take([seed], NOW.date())
    assert root["url"] == "https://www.example.com/"
    row = _page_row(root["url"], FENCED)
    frontier.mark(root, row, None, NOW)
    frontier.add_links(root, row, None, NOW)
    assert set(_queued(frontier)) == {"https://www.example.com/x"} and frontier.links_off_pattern == 3
    for bad in ({"allowance": -1}, {"allowance": "ten"}, {"allowance": True}, {"sites": "example.org"}):
        path.write_text(json.dumps({"id": "s", "entity": "s", "urls": ["https://www.example.com/"], **bad}) + "\n")
        with pytest.raises(ValueError):
            load_seeds(path)


def test_a_seed_at_its_allowance_is_held_counting_pages_in_flight_and_the_count_survives_between_runs() -> None:
    lines = [{"line_id": "s", "seed_id": "s", "parent_line": None, "root_url": "https://www.example.com/", "created_at": NOW,
              "fetches": 2, "content": 1, "yield": 1.0, "relevance": 1.0, "inbound": 0, "generation": 0},
             {"line_id": "s:example.org", "seed_id": "s", "parent_line": "s", "root_url": "https://example.org/", "created_at": NOW,
              "fetches": 1, "content": 1, "yield": 1.0, "relevance": 1.0, "inbound": 0, "generation": 1}]
    seeds = [_seed("s", "https://www.example.com/", allowance=4), _seed("t", "https://www.example.net/")]
    frontier = Frontier(lines=lines)
    frontier.bound(seeds)
    frontier.add_seeds(seeds, NOW)
    for i in range(5):
        frontier._add(f"https://www.example.com/{i}", "s", "s", 1, 1.0, NOW)
    assert frontier.stored("s") == 2   # both its lines
    out = list(iter(lambda: frontier.take(seeds, NOW.date()), None))
    assert Counter(e["seed_id"] for e in out) == {"s": 2, "t": 1}   # 2 stored + 2 out: held
    a, b = (e for e in out if e["seed_id"] == "s")
    frontier.mark(next(e for e in out if e["seed_id"] == "t"), _content(), None, NOW)
    frontier.mark(a, DEAD, None, NOW)   # stored nothing: room again
    c = frontier.take(seeds, NOW.date())
    assert c["seed_id"] == "s"
    frontier.mark(b, _content(), None, NOW)
    frontier.mark(c, _content(), None, NOW)
    assert frontier.stored("s") == 4 and frontier.take(seeds, NOW.date()) is None and frontier.count("queued") == 3
    later = Frontier(lines=[frontier.line("s"), frontier.line("s:example.org")])   # the lines table is what a run saves
    later.bound(seeds)
    assert later.stored("s") == 4 and "s" in later._held


@pytest.mark.parametrize("mode", ["fixed", "bandit", "shadow"])
def test_no_seed_takes_more_than_its_share_of_a_run(mode: str) -> None:
    frontier = Frontier()
    seeds = [_seed("big", "https://www.example.com/", weight=5.0), _seed("small", "https://www.example.org/")]
    frontier.rank(mode)
    frontier.bound(seeds, "source", max_fetches=20, run_share=frontier_module.SEED_RUN_SHARE)   # floor(20 x 0.15) = 3
    frontier.add_seeds(seeds, NOW)
    for i in range(10):
        frontier._add(f"https://www.example.com/{i}", "big", "big", 1, 1.0, NOW)
        frontier._add(f"https://www.example.org/{i}", "small", "small", 1, 1.0, NOW)
    taken = []
    while (entry := frontier.take(seeds, NOW.date())) is not None:
        taken.append(entry["seed_id"])
        frontier.mark(entry, _content(), None, NOW)
    assert Counter(taken) == {"big": 3, "small": 3} and frontier.count("queued") == 16   # the rest stay queued


def test_a_crawl_reports_the_bounds_and_fences_watched_page_links(tmp_path: Path) -> None:
    site = FakeSite({"https://www.example.com/": '<a href="https://example.net/a">a</a> <a href="/p">p</a>',
                     "https://www.example.com/notices": '<a href="https://example.net/b">b</a>', "https://www.example.com/p": "",
                     "https://example.net/a": "", "https://example.net/b": ""})
    store = LocalStore(tmp_path / "store")
    seeds = [_seed("s", "https://www.example.com/", allowance=2)]
    watch = [{"id": "notices", "url": "https://www.example.com/notices", "every_hours": 1.0}]
    engine = Engine(store, site, workdir=tmp_path / "r1", now=lambda: NOW, run_id="r1")
    stats = asyncio.run(crawl(store, engine, seeds, workdir=tmp_path / "r1", max_fetches=10, now=lambda: NOW, watch=watch, scope="source", run_share=None))
    assert not any("example.net" in url for url in site.fetched) and stats["links_out_of_scope"] == 2 and stats["scope"] == "source"
    links = {row["url"] for path in (tmp_path / "store" / "links").rglob("*.parquet") for row in pq.read_table(path).to_pylist()}
    assert {"https://example.net/a", "https://example.net/b"} <= links   # still in the links table
    assert stats["seeds_at_allowance"] == ["s"] and stats["links_off_pattern"] == 0 and stats["seed_patterns_ignored"] == 0


def test_a_document_off_the_fence_found_on_a_seeds_page_is_queued_in_that_line_and_leads_nowhere() -> None:
    links = '<a href="https://files.example.net/r/1.PDF">record</a> <a href="https://files.example.net/r/page">page</a>'
    today, _ = _fenced_page(None)
    opened, _ = _fenced_page("open")
    for frontier in (today, opened):   # open: today's queueing, a crossing like any other
        root = frontier.entry("https://www.example.com/x")
        row = _page_row(root["url"], links)
        frontier.add_links(root, row, None, NOW)
    assert _queued(opened) == _queued(today) and today.entry("https://files.example.net/r/1.PDF")["crossing"]
    frontier, seeds = _fenced_page("source")
    page = frontier.entry("https://www.example.com/x")
    frontier.add_links(page, _page_row(page["url"], links), None, NOW)
    doc = frontier.entry("https://files.example.net/r/1.PDF")
    assert (doc["line_id"], doc["hops"], doc["crossing"]) == ("s", 2, False) and frontier.documents_off_site == 1
    assert not frontier._known("https://files.example.net/r/page") and frontier.links_out_of_scope == 2   # example.net/z, and this
    taken = list(iter(lambda: frontier.take(seeds, NOW.date()), None))
    assert doc in taken
    stored = frontier.stored("s")
    frontier.mark(doc, _page_row(doc["url"], '<a href="https://files.example.net/r/2.pdf">2</a> <a href="https://www.example.com/q">q</a>'), None, NOW)
    assert frontier.line("s:files.example.net") is None and frontier.spawned == 0   # no new line
    assert frontier.stored("s") == stored + 1 and frontier.line("s")["content"] == 2   # counts toward the seed like any page
    frontier.add_links(doc, _page_row(doc["url"], '<a href="https://files.example.net/r/2.pdf">2</a> <a href="https://www.example.com/q">q</a>'), None, NOW)
    assert not frontier._known("https://files.example.net/r/2.pdf") and frontier.documents_off_site == 1   # it leads nowhere


def test_a_retired_seed_does_not_keep_a_starting_url_an_active_seed_lists(tmp_path: Path) -> None:
    site = FakeSite({"https://a.test/": '<a href="/p">p</a>', "https://a.test/p": ""})
    store = LocalStore(tmp_path / "store")

    def go(run: str, seeds: List[Seed]) -> Dict[str, Any]:
        engine = Engine(store, site, workdir=tmp_path / run, now=lambda: NOW, run_id=run)
        return asyncio.run(crawl(store, engine, seeds, workdir=tmp_path / run, max_fetches=10, now=lambda: NOW, scope="source", run_share=None))

    assert go("r1", [_seed("old", "https://a.test/")])["stored_by_seed"] == {"old": 2}
    # The old seed is retired and a new one lists its starting URL: the new seed fetches it as its own start.
    second = go("r2", [_seed("old", "https://a.test/", until=NOW.date() - dt.timedelta(days=1)), _seed("new", "https://a.test/")])
    assert site.fetched[2:] == ["https://a.test/"] and second["stored_by_seed"] == {"old": 0, "new": 1}
    assert second["seed_urls_reread"] == 1 and second["seeds_with_nothing"] == []
    assert second["links_known"] == 1   # /p was fetched under the old seed


def test_a_line_whose_seed_is_inactive_captures_no_links_or_sitemap_urls() -> None:
    frontier = Frontier()
    old = Seed(id="old", entity="old", urls=("https://www.example.com/", "https://x.example.com/"))
    frontier.add_seeds([old], NOW)   # the old seed's lines cover www.example.com and x.example.com
    seeds = [dataclasses.replace(old, until=NOW.date() - dt.timedelta(days=1)), _seed("new", "https://www.example.com/n")]
    frontier.add_seeds(seeds, NOW)
    start = frontier.take(seeds, NOW.date())
    assert start["url"] == "https://www.example.com/n"
    row = _page_row(start["url"], '<a href="/fresh">fresh</a> <a href="https://x.example.com/q">q</a> <a href="/">root</a>')
    frontier.mark(start, row, None, NOW)
    assert frontier.add_links(start, row, None, NOW) == 2 and frontier.links_known == 1   # the root is known
    shape = lambda url: (lambda e: (e["seed_id"], e["line_id"], e["hops"], e["crossing"]))(frontier.entry(url))
    assert shape("https://www.example.com/fresh") == ("new", "new", 1, False)
    assert shape("https://x.example.com/q") == ("new", "new", 1, True)   # a site of its own, not the old seed's line
    assert frontier.add_sitemap("www.example.com", [("https://x.example.com/sm", ""), ("https://www.example.com/sm", "")], NOW) == 2
    assert shape("https://x.example.com/sm")[:2] == shape("https://www.example.com/sm")[:2] == ("new", "new")
    q = frontier.entry("https://x.example.com/q")
    frontier.mark(q, _content(q["url"]), None, NOW)   # its site pays: a line of the new seed, not the old seed's
    assert q["line_id"] == "new:x.example.com" and frontier.line("new:x.example.com")["seed_id"] == "new"


def test_a_seed_back_from_a_pause_crosses_into_its_old_line_again_and_keeps_its_count() -> None:
    frontier = Frontier()
    s, t = _seed("s", "https://www.example.com/"), _seed("t", "https://www.example.net/")
    off = NOW.date() - dt.timedelta(days=1)

    def cross(seeds: List[Seed], seed: Seed, url: str) -> None:
        frontier.add_seeds(seeds, NOW)
        page = frontier.entry(seed.urls[0])
        row = _page_row(page["url"], f'<a href="{url}">h</a>')
        frontier.add_links(page, row, None, NOW)
        frontier.mark(frontier.entry(url), _content(url), None, NOW)   # the crossing pays

    cross([s], s, "https://h.example.org/a")
    cross([dataclasses.replace(s, until=off), t], t, "https://h.example.org/b")   # s paused: t gets a line of its own there
    assert frontier.line("t:h.example.org")["seed_id"] == "t"
    cross([s, dataclasses.replace(t, until=off)], s, "https://h.example.org/c")   # s back, t paused: s's line, not a new one
    assert frontier.line("s:h.example.org")["content"] == 2 and frontier.spawned == 2
    assert frontier.stored("s") == sum(line["content"] for line in frontier._lines.values() if line["seed_id"] == "s")


def test_an_active_seed_claims_its_own_starts_host_from_an_inactive_seeds_line() -> None:
    frontier = Frontier()
    old, s = _seed("old", "https://www.example.com/"), _seed("s", "https://www.example.com/s")
    frontier.add_seeds([old, s], NOW)   # old's line covers the host first
    for url in ("https://www.example.com/", "https://www.example.com/s"):
        frontier.mark(frontier.entry(url), _page_row(url, ""), None, NOW)
    frontier.add_seeds([dataclasses.replace(old, until=NOW.date() - dt.timedelta(days=1)), s], NOW)   # s's start is its own
    page = frontier.entry("https://www.example.com/s")
    frontier.add_links(page, _page_row(page["url"], '<a href="/x">x</a>'), None, NOW)
    x = frontier.entry("https://www.example.com/x")
    assert (x["seed_id"], x["line_id"], x["hops"], x["crossing"]) == ("s", "s", 1, False)   # its own site, not a crossing


def test_a_retired_seeds_queued_entries_join_the_active_seed_covering_their_host(tmp_path: Path) -> None:
    pages = [f"https://a.test/p{i}" for i in range(5)]
    site = FakeSite({"https://a.test/": "".join(f'<a href="{p}">p</a>' for p in pages),
                     "https://a.test/new": "".join(f'<a href="{p}">p</a>' for p in pages), **{p: "" for p in pages}})
    store = LocalStore(tmp_path / "store")

    def go(run: str, seeds: List[Seed], max_fetches: int) -> Dict[str, Any]:
        engine = Engine(store, site, workdir=tmp_path / run, now=lambda: NOW, run_id=run)
        return asyncio.run(crawl(store, engine, seeds, workdir=tmp_path / run, max_fetches=max_fetches, now=lambda: NOW, scope="source", run_share=None))

    assert go("r1", [_seed("old", "https://a.test/")], 1)["stored_by_seed"] == {"old": 1}   # its links wait on disk
    # The old seed is replaced by one starting elsewhere on its site: before, its links there were known and never taken.
    seeds = [_seed("old", "https://a.test/", until=NOW.date() - dt.timedelta(days=1)), _seed("new", "https://a.test/new", deny=(re.compile("p4$"),))]
    second = go("r2", seeds, 20)
    assert second["stored_by_seed"] == {"old": 0, "new": 5} and sorted(site.fetched[1:]) == sorted(["https://a.test/new", *pages[:4]])
    assert second["seed_entries_reowned"] == 4   # p4 is outside the new seed's patterns: it stays the old seed's
    assert second["queued_by_seed"] == {"new": 0}
    after = Frontier.load(store, tmp_path / "check2")
    after.bound(seeds, "source")
    after.add_seeds(seeds, NOW)
    p4 = after.entry(pages[4]) or {}
    assert after.line("new")["content"] == 5 and p4.get("seed_id", "old") == "old"


def test_a_seed_may_name_a_lane_and_ask_for_the_browser_and_bad_values_stop_the_load(tmp_path: Path) -> None:
    path = tmp_path / "seeds.jsonl"
    path.write_text(json.dumps({"id": "s", "entity": "s", "urls": ["https://www.example.com/"], "lane": "mac", "browser": True}) + "\n"
                    + json.dumps({"id": "t", "entity": "t", "urls": ["https://example.org/"]}) + "\n")
    s, t = load_seeds(path)
    assert (s.lane, s.browser, t.lane, t.browser) == ("mac", True, "", False)
    for bad in ({"lane": "Mac"}, {"lane": "a/b"}, {"lane": 7}, {"browser": "yes"}):
        path.write_text(json.dumps({"id": "s", "entity": "s", "urls": ["https://www.example.com/"], **bad}) + "\n")
        with pytest.raises(ValueError):
            load_seeds(path)

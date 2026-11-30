import json
import subprocess
import sys
from pathlib import Path
from typing import List

import pytest

from frontier_crawler import __main__ as cli
from frontier_crawler.storage.store import LocalStore


def test_a_steering_file_is_optional_and_a_broken_one_is_ignored_and_counted(tmp_path: Path) -> None:
    store = LocalStore(tmp_path / "store")
    assert cli._steer(store, tmp_path / "w0") == ({}, 0)
    for n, text in enumerate([
        '{"version": 1, "generated": "2026-11-12T00:00:00Z", "sites": {"example.com": 0.5, "example.org": 0}}',
        '{"version": 2, "sites": {"example.com": 0.5}}', '{"version": 1, "sites": {"example.com": -1}}',
        '{"version": 1, "sites": {"example.com": "high"}}', '{"version": 1}', "[1]", "not json",
    ]):
        (tmp_path / "store" / "config").mkdir(parents=True, exist_ok=True)
        (tmp_path / "store" / "config" / "steer.json").write_text(text)
        expected = ({"example.com": 0.5, "example.org": 0.0}, 0) if n == 0 else ({}, 1)
        assert cli._steer(store, tmp_path / f"w{n + 1}") == expected, text


def test_a_ranking_file_is_optional_and_a_broken_one_runs_the_fixed_rule_and_is_counted(tmp_path: Path) -> None:
    store = LocalStore(tmp_path / "store")
    assert cli._ranking(store, tmp_path / "w0") == (("fixed", 1.0), "source", 0)
    (tmp_path / "store" / "config").mkdir(parents=True)
    for n, (text, expected) in enumerate([
        ('{"version": 1, "mode": "bandit", "temperature": 0.5}', (("bandit", 0.5), "source", 0)), ('{"version": 1, "mode": "shadow"}', (("shadow", 1.0), "source", 0)),
        ('{"version": 1, "mode": "fixed", "temperature": 0}', (("fixed", 0.0), "source", 0)),
        ('{"version": 1, "mode": "bandit", "scope": "open"}', (("bandit", 1.0), "open", 0)),
        ('{"version": 1, "mode": "bandit", "scope": "wide"}', (("fixed", 1.0), "source", 1)),
        ('{"version": 1, "mode": "greedy"}', (("fixed", 1.0), "source", 1)), ('{"version": 2, "mode": "bandit"}', (("fixed", 1.0), "source", 1)),
        ('{"version": 1, "mode": "bandit", "temperature": -1}', (("fixed", 1.0), "source", 1)), ('{"version": 1, "mode": "bandit", "temperature": "NaN"}', (("fixed", 1.0), "source", 1)),
        ('{"version": 1}', (("fixed", 1.0), "source", 1)), ("[1]", (("fixed", 1.0), "source", 1)), ("not json", (("fixed", 1.0), "source", 1)),
    ]):
        (tmp_path / "store" / "config" / "ranking.json").write_text(text)
        assert cli._ranking(store, tmp_path / f"w{n + 1}") == expected, text


def test_a_watch_file_is_optional_and_a_broken_one_or_bad_entries_are_ignored_and_counted(tmp_path: Path) -> None:
    store = LocalStore(tmp_path / "store")
    assert cli._watch(store, tmp_path / "w0") == ([], 0, 0)
    good = {"id": "notices", "url": "https://A.test/notices#top", "every_hours": 6}
    bad = [{"id": "notices", "url": "https://a.test/again", "every_hours": 1}, {"id": "rel", "url": "/notices", "every_hours": 1},
           {"id": "zero", "url": "https://a.test/z", "every_hours": 0}, {"id": "nan", "url": "https://a.test/n", "every_hours": "nan"},
           {"id": "a b", "url": "https://a.test/s", "every_hours": 1}, {"id": 7, "url": "https://a.test/i", "every_hours": 1},
           {"url": "https://a.test/missing"}, "not an object"]
    (tmp_path / "store" / "config").mkdir(parents=True)
    for n, (text, expected) in enumerate([
        (json.dumps({"version": 1, "generated": "2026-11-12T00:00:00Z", "urls": [good, *bad]}),
         ([{"id": "notices", "url": "https://a.test/notices", "every_hours": 6.0}], 0, len(bad))),
        ('{"version": 2, "urls": []}', ([], 1, 0)), ('{"version": 1, "urls": {}}', ([], 1, 0)), ("[1]", ([], 1, 0)), ("not json", ([], 1, 0)),
    ]):
        (tmp_path / "store" / "config" / "watch.json").write_text(text)
        assert cli._watch(store, tmp_path / f"w{n + 1}") == expected, text


def test_a_run_prints_counts_only_and_records_the_rest_in_the_store(tmp_path: Path, monkeypatch, capsys) -> None:
    monkeypatch.setattr(cli, "open_store", lambda: LocalStore(tmp_path))

    async def job(args, ctx):
        ctx["stats"] = {"stored": 3, "stopped_by": "max_minutes", "seed_url_problems": {"https://secret.test/": "error"}}
        raise RuntimeError("could not reach https://secret.test/")

    with pytest.raises(SystemExit) as stopped:
        cli._run(type("Args", (), {"command": "crawl"})(), {"max_minutes": 1}, job)
    printed = capsys.readouterr()
    assert "secret.test" not in printed.out + printed.err + str(stopped.value)
    assert json.loads(printed.out) == {"status": "failed", "stopped_by": "max_minutes", "stored": 3}
    (record,) = [json.loads(p.read_text()) for p in (tmp_path / "runs").glob("*-crawl.json")]
    assert record["status"] == "failed" and "secret.test" in record["notes"][0] and record["stats"]["stored"] == 3


def test_a_library_warning_naming_a_host_stays_out_of_the_log(tmp_path: Path) -> None:
    script = f"""
import warnings
from frontier_crawler import __main__ as cli
from frontier_crawler.storage.store import LocalStore
cli.open_store = lambda: LocalStore({str(tmp_path)!r})
async def job(args, ctx):
    warnings.warn("retrying https://secret.test/")
cli._judge = job
cli.main(["judge"])
"""
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, cwd=Path(__file__).parent.parent, timeout=60)
    assert done.returncode == 0 and "secret.test" not in done.stdout + done.stderr


def test_a_run_prints_why_judging_stopped_as_numbers(tmp_path: Path, monkeypatch, capsys) -> None:
    monkeypatch.setattr(cli, "open_store", lambda: LocalStore(tmp_path))

    async def job(args, ctx):
        ctx["stats"] = {"judged": 0, "jev_stopped": "Jev refused 3 calls in a row (HTTP 401); judging stopped for this run",
                        "jev_stop_status": 401, "jev_rejected_documents": 2, "jev_rejections_by_status": {"401": 3, "422": 2},
                        "stored_by_seed": {"secret-seed": 4}}
        ctx["status"] = "partial"

    cli._run(type("Args", (), {"command": "judge"})(), {}, job)
    assert json.loads(capsys.readouterr().out) == {"status": "partial", "stopped_by": None, "judged": 0, "jev_stop_status": 401,
                                                   "jev_rejected_documents": 2, "jev_rejections_by_status": {"401": 3, "422": 2}}


def test_a_derived_run_paces_by_the_kept_crawl_delays_and_queues_followed_links(tmp_path: Path, monkeypatch, capsys) -> None:
    import datetime as dt

    import httpx

    from frontier_crawler.frontier import Frontier, Seed
    from frontier_crawler.harvester import throttle as throttle_module

    now = dt.datetime(2026, 11, 14, tzinfo=dt.timezone.utc)
    store = LocalStore(tmp_path / "store")
    frontier = Frontier(hosts=[{"host": "list.test", "crawl_delay_s": 2.5}])
    frontier.add_seeds([Seed(id="s", entity="s", urls=("https://list.test/",))], now)
    store.put_many(frontier.save(tmp_path / "w"), "state")
    clients = tmp_path / "clients"
    clients.mkdir()
    (clients / "notices.json").write_text(json.dumps({
        "id": "notices", "entity": "notices", "seed_id": "s", "reply": "html", "follow": r"/notice/\d+$",
        "request": {"url": "https://list.test/notices"}, "fingerprint": {"contains": ["Notices"]}}), encoding="utf-8")
    page = '<html><h1>Notices</h1><a href="/notice/1">one</a><a href="/help">help</a></html>'
    monkeypatch.setattr(cli, "open_store", lambda: store)
    monkeypatch.setattr(cli, "_api_client", lambda: httpx.AsyncClient(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, text=page, headers={"content-type": "text/html"}))))
    gaps = []
    original = throttle_module.HostThrottle.__init__

    def spy(self, *args, **kwargs):
        original(self, *args, **kwargs)
        gaps.append(dict(self.intervals))

    monkeypatch.setattr(throttle_module.HostThrottle, "__init__", spy)
    args = type("Args", (), {"command": "derived", "check": None, "clients": str(clients), "min_interval": 1.0})()
    cli._run(args, {}, cli._derived)
    assert gaps == [{"list.test": 2.5}] and "list.test" not in capsys.readouterr().out
    (record,) = [json.loads(p.read_text()) for p in (tmp_path / "store" / "runs").glob("*-derived.json")]
    assert record["stats"]["clients"] == {"notices": {"status": "ok", "pages": 1, "followed": 1}}
    later = Frontier.load(store, tmp_path / "check")
    assert later._known("https://list.test/notice/1") and later.crawl_delay == {"list.test": 2.5}


def test_pdf_bodies_defaults_to_text_only_and_a_wrong_value_stops_the_run(monkeypatch) -> None:
    monkeypatch.delenv("CRAWLER_PDF_BODIES", raising=False)
    assert cli.pdf_bodies() == "text_only"
    monkeypatch.setenv("CRAWLER_PDF_BODIES", "keep")
    assert cli.pdf_bodies() == "keep"
    monkeypatch.setenv("CRAWLER_PDF_BODIES", "all")
    with pytest.raises(SystemExit):
        cli.pdf_bodies()


def test_a_lane_crawls_only_its_seeds_with_its_own_state_and_the_main_crawl_only_the_rest(tmp_path: Path, monkeypatch) -> None:
    import asyncio

    from frontier_crawler.harvester.cascade import ScrapeResult

    fetched: List[str] = []
    rendered: List[frozenset] = []
    text = "The port authority published the berth schedule and the tariff for bulk cargo. " * 12

    class FakeCascade:
        def __init__(self, throttle=None, render_sites=frozenset()) -> None:
            rendered.append(render_sites)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc) -> None:
            return None

        async def fetch(self, url, timeout=None, connect=None):
            fetched.append(url)
            body = f"<html><body><p>{text}</p></body></html>".encode()
            return ScrapeResult(url, 200, body, text, len(text.split()), "DOM_TRAFILATURA", None, "text/html")

        async def sitemap_entries(self, origin):
            return [], 0, 0

    store = LocalStore(tmp_path / "store")
    (tmp_path / "store" / "config").mkdir(parents=True)
    (tmp_path / "store" / "config" / "seeds.jsonl").write_text(
        json.dumps({"id": "main", "entity": "m", "urls": ["https://a.test/"]}) + "\n"
        + json.dumps({"id": "home", "entity": "h", "urls": ["https://b.test/"], "lane": "mac", "browser": True}) + "\n")
    (tmp_path / "store" / "config" / "watch.json").write_text(json.dumps({"version": 1, "urls": [{"id": "w", "url": "https://c.test/", "every_hours": 1}]}))
    monkeypatch.setattr(cli, "HarvesterCascade", FakeCascade)
    monkeypatch.delenv("JEV_API_KEY", raising=False)

    def run(lane: str) -> dict:
        ctx = {"store": store, "status": "ok", "notes": [], "stats": {}}
        args = type("Args", (), {"lane": lane, "min_interval": 0.0, "concurrency": 2, "max_fetches": 10, "max_minutes": None})()
        asyncio.run(cli._crawl(args, ctx))
        return ctx["stats"]

    run("mac")
    assert fetched == ["https://b.test/"] and rendered == [frozenset({"b.test"})]   # no watched page, no main seed
    assert (tmp_path / "store" / "state" / "lanes" / "mac" / "lines.parquet").is_file()
    assert not (tmp_path / "store" / "state" / "lines.parquet").exists() and list((tmp_path / "store" / "fetches").rglob("*.parquet"))
    fetched.clear()
    run("")
    assert set(fetched) == {"https://a.test/", "https://c.test/"} and rendered[-1] == frozenset()
    assert (tmp_path / "store" / "state" / "lines.parquet").is_file()


def test_a_lane_run_record_is_named_for_its_lane_and_a_bad_lane_is_refused(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(cli, "open_store", lambda: LocalStore(tmp_path))

    async def job(args, ctx):
        ctx["stats"] = {"stored": 1}

    cli._run(type("Args", (), {"command": "crawl"})(), {"lane": "mac"}, job)
    assert [p.name.endswith("-crawl-mac.json") for p in (tmp_path / "runs").iterdir()] == [True]
    with pytest.raises(SystemExit):
        cli.main(["crawl", "--lane", "../x"])

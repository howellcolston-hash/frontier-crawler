import datetime as dt
import json

import pytest

from tools import clock, watch

NOW = dt.datetime(2026, 12, 28, tzinfo=dt.timezone.utc)
DAILY = [s for s in clock.SLOTS if " " not in s[0]]


def runs(conclusion):
    return [{"display_title": title, "conclusion": conclusion} for _, _, title, _, _ in DAILY]


def test_daily_runs_without_a_success_are_named():
    assert watch.quiet(runs("success")) == []
    assert watch.quiet(runs("success")[1:] + runs("failure")) == []   # its other slots succeeded
    named = watch.quiet(runs("failure") + [{"display_title": "jobs scout", "conclusion": "success"}])
    assert len(named) == len({s[2].strip() for s in DAILY}) - 1 and not any("scout" in n or "refresh" in n for n in named)
    assert watch.quiet([]) and watch.quiet([{"display_title": "crawl crawl", "conclusion": None}])


@pytest.mark.parametrize("status,expires,said", [
    (401, None, "refused"), (200, None, ""), (200, "2027-01-05 05:00:00 UTC", "ends within 14 days"),
    (200, "2027-01-05 05:00:00 -0500", "ends within 14 days"), (200, "2027-12-05 05:00:00 UTC", ""), (502, None, ""), (0, None, ""),
    (200, "2027-01-05", "ends within 14 days"), (200, "Tue, 05 Jan 2027", "could not be read")])
def test_the_credential_is_checked_before_it_ends(status, expires, said):
    got = watch.credential(status, expires, NOW)
    assert (said in got[0]) if said else got == []


def test_one_issue_opened_updated_and_closed(monkeypatch):
    calls, issue = [], []

    def gh(*a):
        calls.append(a)
        return json.dumps(issue)
    monkeypatch.setattr(watch, "gh", gh)
    assert watch.tell([]) == "nothing to say" and len(calls) == 1
    assert watch.tell(["a"]) == "opened" and "body=- a" in calls[-1]
    issue.append({"title": watch.TITLE, "number": 7, "body": "- a"})
    n = len(calls)
    assert watch.tell(["a"]) == "unchanged" and len(calls) == n + 1
    assert watch.tell(["a", "b"]) == "updated" and "body=- a\n- b" in calls[-1] and "PATCH" in calls[-2]
    assert watch.tell([]) == "closed" and "state=closed" in calls[-2]


def test_the_token_is_never_printed(monkeypatch, capsys):
    monkeypatch.setattr(watch.urllib.request, "urlopen", lambda *a, **k: (_ for _ in ()).throw(OSError("secret")))
    assert watch.ask("secret\n") == (0, None) == watch.ask("sec\nret")
    assert "sec" not in capsys.readouterr().out

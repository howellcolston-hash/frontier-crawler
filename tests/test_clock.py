import datetime as dt
import pathlib

from tools import clock

UTC = dt.timezone.utc


def at(h, m, day=24):
    return dt.datetime(2026, 11, day, h, m, tzinfo=UTC)


def test_window_and_catch_up():
    s = clock.due(at(0, 30), at(6, 0))
    titles = [(t.strftime("%H:%M"), title) for t, _, title, _ in s]
    # 00:17 crawl is 13 minutes late, inside its grace; 06:17 is past the window's end
    assert titles[0] == ("00:17", "crawl crawl") and ("06:17", "crawl crawl") not in titles
    assert [t for t, _, _, _ in s] == sorted(t for t, _, _, _ in s)
    assert ("02:31", "jobs collection daily") in titles


def test_grace_drops_stale_slots_and_wraps_midnight():
    s = clock.due(at(23, 0), at(23, 0) + clock.WINDOW)
    titles = [(t.strftime("%H:%M"), title) for t, _, title, _ in s]
    assert ("18:17", "crawl crawl") not in titles  # 4h43 late: over its grace
    assert ("00:17", "crawl crawl") in titles and ("02:31", "jobs collection daily") in titles


def test_a_weekly_slot_fires_on_its_day_only():
    def refreshes(day):
        return [t for t, _, title, _ in clock.due(at(12, 0, day), at(12, 0, day) + clock.WINDOW) if title == "jobs refresh "]
    assert refreshes(29) == [at(14, 47, 29)]  # a Sunday
    assert not any(refreshes(d) for d in range(23, 29))


def test_every_slot_has_a_title_the_workflows_produce():
    wfs = pathlib.Path(__file__).resolve().parents[1] / ".github" / "workflows"
    assert "run-name: \"crawl ${{ inputs.command || 'crawl' }}\"" in (wfs / "crawl.yml").read_text()
    assert ("run-name: \"jobs ${{ inputs.job }} ${{ (inputs.command == 'daily' || inputs.command == 'digest' || "
            "inputs.command == 'sync') && inputs.command || '' }}\"") in (wfs / "jobs.yml").read_text()
    for hm, wf, title, inputs, grace in clock.SLOTS:
        dt.time.fromisoformat(hm.split()[-1])
        assert grace > 0
        if wf == "crawl.yml":
            assert title == f"crawl {inputs['command']}"
        else:
            shown = inputs.get("command", "") if inputs.get("command") in ("daily", "digest", "sync") else ""
            assert title == f"jobs {inputs['job']} {shown}"

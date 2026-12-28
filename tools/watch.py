"""The watch (.github/workflows/watch.yml): tells the owner when the daily runs stop working.

The other checks live in the private repository and run through the same credential and runners as the jobs they check, so
when the credential lapsed on 2026-12-18 every job failed for eight days and no report said so. This one needs neither.
It opens one issue here, which GitHub mails to the owner, comments when the problems change and closes it when they are gone.
"""
import datetime as dt
import json
import os
import sys
import urllib.error
import urllib.request

from tools.clock import REPO, SLOTS, gh

HOURS = 56         # PROVISIONAL: a daily run with no success for this long: two in a row missed or failed, and the longest run plus a queue
EXPIRY_DAYS = 14   # PROVISIONAL: say so this long before the credential ends
TITLE = "Daily runs need attention"
PRIVATE = "https://api.github.com/repos/howellcolston-hash/horizon-data"


def quiet(runs: list[dict], slots=SLOTS) -> list[str]:
    """The daily runs with no success among the last HOURS' runs. Weekly ones are left to the private gap check."""
    ok = {r["display_title"].strip() for r in runs if r["conclusion"] == "success"}
    return [f"`{t}`: no success in {HOURS} hours" for t in sorted({title.strip() for hm, _, title, _, _ in slots if " " not in hm} - ok)]


def credential(status: int, expires: str | None, now: dt.datetime) -> list[str]:
    todo = "Make a new one (docs/bridge.md there, \"The token\")."
    if status in (401, 404):
        return [f"The credential for the private repository is refused, so every job fails. {todo}"]
    if not expires:
        return []
    try:   # "2027-12-18 05:00:00 UTC", or with an offset in place of UTC
        end = dt.datetime.fromisoformat(expires.replace(" UTC", "+00:00").replace(" -", "-").replace(" +", "+"))
        end = end if end.tzinfo else end.replace(tzinfo=dt.timezone.utc)
    except ValueError:
        return ["When the credential for the private repository ends could not be read (tools/watch.py)."]
    return [f"The credential for the private repository ends within {EXPIRY_DAYS} days. {todo}"] if end - now < dt.timedelta(days=EXPIRY_DAYS) else []


def ask(token: str) -> tuple[int, str | None]:
    """The status and the credential's end; 0 when GitHub could not be asked. Never raises: an error's text can hold the token."""
    try:
        req = urllib.request.Request(PRIVATE, headers={"Authorization": f"Bearer {token.strip()}", "User-Agent": "watch"})
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, r.headers.get("github-authentication-token-expiration")
    except urllib.error.HTTPError as e:
        return e.code, None
    except Exception:  # noqa: BLE001
        print("the credential could not be checked this time")
        return 0, None


def recent(now: dt.datetime) -> list[dict]:
    since, out = f"{now - dt.timedelta(hours=HOURS):%Y-%m-%dT%H:%M:%SZ}", []
    for page in range(1, 11):   # GitHub lists at most 1,000
        got = json.loads(gh("api", f"repos/{REPO}/actions/runs?per_page=100&page={page}&event=workflow_dispatch&created=>={since}"))["workflow_runs"]
        out += got
        if len(got) < 100:
            break
    return out


def tell(problems: list[str]) -> str:
    """Bring the one open issue in line with the problems; what was done."""
    issues = json.loads(gh("api", f"repos/{REPO}/issues?state=open&creator=github-actions[bot]&per_page=100"))
    issue = next((i for i in issues if i["title"] == TITLE), None)
    body = "\n".join(f"- {p}" for p in problems)
    if not issue:
        if problems:
            gh("api", f"repos/{REPO}/issues", "-f", f"title={TITLE}", "-f", f"body={body}", "-f", f"assignees[]={REPO.split('/')[0]}")
        return "opened" if problems else "nothing to say"
    at = f"repos/{REPO}/issues/{issue['number']}"
    if (issue["body"] or "").replace("\r", "").strip() == body:
        return "unchanged"
    gh("api", "-X", "PATCH", at, *(("-f", f"body={body}") if problems else ("-f", "state=closed")))   # before the comment: were it to fail, each run would comment again
    gh("api", f"{at}/comments", "-f", f"body={body or 'All daily runs work again.'}")
    return "updated" if problems else "closed"


def main() -> int:
    now = dt.datetime.now(dt.timezone.utc)
    problems = credential(*ask(os.environ["TOKEN"]), now) + quiet(recent(now))
    print(f"{len(problems)} problem(s), issue {tell(problems)}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:  # noqa: BLE001 - the log is public
        sys.exit(f"failed: {type(e).__name__}")

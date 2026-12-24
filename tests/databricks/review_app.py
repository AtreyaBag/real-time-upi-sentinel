"""Test the deployed review app over HTTP, as the signed-in user.

    APP_TOKEN=$(databricks auth token -p <profile> | jq -r .access_token) \\
        python tests/databricks/review_app.py https://<app url>

Only for the test target, because it decides on real alerts. It can run any number of times. Its
last line lists what it decided, to compare with ``silver.analyst_labels`` after a sync_review run.
"""

import json
import os
import statistics
import sys
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

URL = sys.argv[1].rstrip("/")
if "-review-test-" not in URL:
    raise SystemExit("This test decides on alerts, so it runs only on the app of the test target")
HEADERS = {
    "Authorization": f"Bearer {os.environ['APP_TOKEN']}",
    "Content-Type": "application/json",
    "X-Requested-With": "review-app",
}
STATUS = {"BLOCK": "BLOCKED", "CLEAR": "CLEARED", "ESCALATE": "ESCALATED"}
failed = []


def call(path, body=None, headers=HEADERS):
    data = json.dumps(body).encode() if body else None
    request = urllib.request.Request(URL + path, data, headers)
    try:
        with urllib.request.urlopen(request, timeout=90) as answer:
            return answer.status, json.load(answer)
    except urllib.error.HTTPError as error:
        text = error.read()
        try:
            return error.code, json.loads(text)
        except ValueError:
            return error.code, {}


def expect(name, actual, expected):
    passed = actual == expected
    print(f"{'PASS' if passed else 'FAIL'}  {name}")
    if not passed:
        print(f"      expected {expected!r}, got {actual!r}")
        failed.append(name)


def decision(alert, choice=None, version=None, note="Automated test"):
    """A decision that changes the alert's status, whatever it is now."""
    choice = choice or ("CLEAR" if alert["status"] == "BLOCKED" else "BLOCK")
    version = alert["version"] if version is None else version
    return {
        "decision_id": str(uuid.uuid4()),
        "version": version,
        "decision": choice,
        "note": note,
    }


def decide(alert, body, headers=HEADERS):
    return call(f"/api/alerts/{alert['txn_id']}/decisions", body, headers)


def read(alert):
    return call(f"/api/alerts/{alert['txn_id']}")[1]


started = time.monotonic()
code, summary = call("/api/summary")
expect("the app answers", code, 200)
if code != 200:
    raise SystemExit(f"{code}: {summary}")
print(f"INFO  first answer after {time.monotonic() - started:.1f} s, counts {summary['counts']}")
me = summary["analyst"]

rows = [
    row for status in ("OPEN", *STATUS.values()) for row in call(f"/api/alerts?status={status}")[1]
]
expect("there are at least 4 alerts to decide on", len(rows) >= 4, True)
one, two, three, four = rows[:4]

# Once, however often it is sent
body = decision(one)
with ThreadPoolExecutor(5) as pool:
    answers = list(pool.map(lambda _: decide(one, body), range(5)))
after = read(one)
expect("a request sent 5 times succeeds each time", [code for code, _ in answers], [200] * 5)
expect("and is stored once", after["version"], one["version"] + 1)
expect("under the signed-in name", after["decisions"][0]["decided_by"], me)

# A change of mind
undo = "CLEAR" if after["status"] == "BLOCKED" else "BLOCK"
code, answer = decide(one, decision(after, undo, note=""))
expect("changing a decision needs a note", (code, answer.get("kind")), (422, "note_required"))
code, after = decide(one, decision(after, undo, note="A mistake"))
expect("and works with one", (code, after.get("status")), (200, STATUS[undo]))
expect("and the history keeps both", len(after["decisions"]) >= 2, True)

# An old version, then a race
code, answer = decide(one, decision(after, version=one["version"]))
expect("a decision on an old version is refused", (code, answer.get("kind")), (409, "conflict"))
expect("and the answer shows the current one", answer["alert"]["version"], after["version"])
bodies = [decision(two) for _ in range(8)]
with ThreadPoolExecutor(8) as pool:
    codes = sorted(pool.map(lambda b: decide(two, b)[0], bodies))
expect("of 8 decisions at the same moment, one is stored", codes, [200] + [409] * 7)
expect("and the version moved by one", read(two)["version"], two["version"] + 1)

# The rules
three = read(three)
if three["status"] == "ESCALATED":
    three = decide(three, decision(three))[1]
code, answer = decide(three, decision(three, "ESCALATE", note=" "))
expect("escalating needs a note", (code, answer.get("kind")), (422, "note_required"))
code, answer = decide(three, decision(three, "ESCALATE", note="₹ हिन्दी <b>"))
expect("escalating with a note works", (code, answer.get("status")), (200, "ESCALATED"))
expect("the note is stored as it is", answer["decisions"][0]["note"], "₹ हिन्दी <b>")

# Who is asking
code, answer = decide(four, decision(four), HEADERS | {"X-Forwarded-Email": "someone@example.com"})
expect("a made-up name in the request is ignored", answer["decisions"][0]["decided_by"], me)
unsafe = {k: v for k, v in HEADERS.items() if k != "X-Requested-With"}
expect("another site cannot decide", decide(four, decision(four), unsafe)[0], 403)
try:
    with urllib.request.urlopen(URL + "/api/summary", timeout=30) as answer:
        inside = "analyst" in answer.read().decode()
except urllib.error.HTTPError:
    inside = False
expect("nobody gets in without signing in", inside, False)

times = []
for _ in range(20):
    started = time.monotonic()
    call(f"/api/alerts/{one['txn_id']}")
    times.append(time.monotonic() - started)
median, worst = statistics.median(times) * 1000, max(times) * 1000
print(f"INFO  opening an alert takes {median:.0f} ms (median of 20, slowest {worst:.0f} ms)")

now = {a["txn_id"]: read(a)["status"] for a in (one, two, three, four)}
print(f"INFO  decided: {json.dumps(now)}")
if failed:
    raise SystemExit(f"{len(failed)} checks failed: {', '.join(failed)}")
print("All checks passed")

"""The review app against a real Postgres: deciding, colliding, and losing the database."""

import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest
from fastapi.testclient import TestClient

from app import create_app
from postgres import Proxy, add_alerts
from store import Store
from upi_sentinel import review_queue

ANITA, RAVI = "anita@example.com", "ravi@example.com"


def client_for(conninfo, retry_for=5.0):
    return TestClient(create_app(Store(conninfo, retry_for=retry_for)))


@pytest.fixture
def app(server, queue):
    """The app with its own limited role, on an empty queue."""
    review_queue.set_up(queue, "app")
    with client_for(server.conninfo("app", queue.info.dbname)) as client:
        yield client


def decide(client, name="T1", who=ANITA, decision="BLOCK", version=0, note="", request=None):
    return client.post(
        f"/api/alerts/{name}/decisions",
        json={
            "decision_id": request or str(uuid.uuid4()),
            "version": version,
            "decision": decision,
            "note": note,
        },
        headers={"x-forwarded-email": who, "x-requested-with": "review-app"},
    )


def get(client, path, who=ANITA):
    return client.get(path, headers={"x-forwarded-email": who})


def stored(queue):
    query = "SELECT txn_id, version, decision, note, decided_by FROM review.decisions ORDER BY 1, 2"
    return queue.execute(query).fetchall()


def status(queue, name="T1"):
    query = "SELECT status, version FROM review.alerts WHERE txn_id = %s"
    return queue.execute(query, (name,)).fetchone()


# Deciding


@pytest.mark.parametrize(
    ("decision", "note", "result"),
    [
        ("BLOCK", "", "BLOCKED"),
        ("CLEAR", "", "CLEARED"),
        ("ESCALATE", "Call the bank", "ESCALATED"),
    ],
)
def test_a_decision_is_stored_once_with_who_and_when(app, queue, decision, note, result):
    add_alerts(queue, "T1")
    answer = decide(app, decision=decision, note=note)
    assert answer.status_code == 200
    body = answer.json()
    assert (body["status"], body["version"]) == (result, 1)
    assert body["decisions"][0]["decided_by"] == ANITA
    assert body["decisions"][0]["decided_at"]
    assert stored(queue) == [("T1", 1, decision, note, ANITA)]
    assert status(queue) == (result, 1)


def test_a_double_click_stores_one_decision(app, queue):
    add_alerts(queue, "T1")
    request = str(uuid.uuid4())
    with ThreadPoolExecutor(4) as pool:
        answers = list(pool.map(lambda _: decide(app, request=request), range(4)))
    assert [a.status_code for a in answers] == [200] * 4
    assert len(stored(queue)) == 1


def test_an_id_cannot_be_used_for_another_decision(app, queue):
    add_alerts(queue, "T1", "T2")
    request = str(uuid.uuid4())
    assert decide(app, request=request).status_code == 200
    for changes in ({"name": "T2"}, {"decision": "CLEAR"}, {"who": RAVI}):
        answer = decide(app, request=request, **changes)
        assert (answer.status_code, answer.json()["kind"]) == (409, "id_reused")
    assert len(stored(queue)) == 1


def test_changing_a_decision_needs_a_note_and_keeps_the_first_one(app, queue):
    add_alerts(queue, "T1")
    decide(app)
    refused = decide(app, decision="CLEAR", version=1, note="  ")
    assert (refused.status_code, refused.json()["kind"]) == (422, "note_required")
    assert decide(app, decision="CLEAR", version=1, note="Customer called", who=RAVI).is_success
    assert stored(queue) == [
        ("T1", 1, "BLOCK", "", ANITA),
        ("T1", 2, "CLEAR", "Customer called", RAVI),
    ]


def test_an_escalated_alert_can_be_settled_without_a_note(app, queue):
    add_alerts(queue, "T1")
    assert decide(app, decision="ESCALATE").status_code == 422
    assert decide(app, decision="ESCALATE", note="Unsure").is_success
    assert decide(app, version=1, who=RAVI).is_success
    assert status(queue) == ("BLOCKED", 2)


def test_the_same_status_again_is_refused(app, queue):
    add_alerts(queue, "T1")
    decide(app)
    answer = decide(app, version=1, note="Again")
    assert (answer.status_code, answer.json()["kind"]) == (409, "no_change")


@pytest.mark.parametrize(
    "changes", [{"decision": "DELETE"}, {"version": -1}, {"note": "x" * 1001}, {"request": "1"}]
)
def test_invalid_requests_store_nothing(app, queue, changes):
    add_alerts(queue, "T1")
    assert decide(app, **changes).status_code == 422
    assert stored(queue) == []


def test_text_is_stored_as_it_is(app, queue):
    add_alerts(queue, "T1")
    note = "<script>alert('x')</script>'; DROP TABLE review.alerts; -- ₹ हिन्दी"
    assert decide(app, note=note).json()["decisions"][0]["note"] == note
    assert decide(app, name="T1'; --").status_code == 404
    assert decide(app, name="missing").status_code == 404


def test_a_null_character_is_refused(app, queue):
    add_alerts(queue, "T1")
    assert decide(app, note="a\x00b").status_code == 422
    assert get(app, "/api/alerts/T%001").status_code == 422
    assert stored(queue) == []


# Two analysts


def test_the_second_analyst_is_told_who_decided_first(app, queue):
    add_alerts(queue, "T1")
    assert decide(app, who=ANITA, decision="BLOCK").is_success
    answer = decide(app, who=RAVI, decision="CLEAR")
    assert (answer.status_code, answer.json()["kind"]) == (409, "conflict")
    now = answer.json()["alert"]
    assert (now["status"], now["version"]) == ("BLOCKED", 1)
    assert now["decisions"][0]["decided_by"] == ANITA
    assert len(stored(queue)) == 1


def test_many_analysts_at_the_same_moment_store_one_decision(app, queue):
    names = [f"T{n}" for n in range(10)]
    add_alerts(queue, *names)
    start = threading.Barrier(5)

    def analyst(number):
        start.wait()
        choice = ("BLOCK", "CLEAR")[number % 2]
        return [decide(app, n, f"a{number}@example.com", choice).status_code for n in names]

    with ThreadPoolExecutor(5) as pool:
        codes = list(pool.map(analyst, range(5)))
    for each in zip(*codes, strict=True):
        assert sorted(each) == [200, 409, 409, 409, 409]
    assert [(name, version) for name, version, *_ in stored(queue)] == [(n, 1) for n in names]


# Reading


def test_an_empty_queue_is_a_normal_answer(app):
    assert get(app, "/api/summary").json() == {
        "analyst": ANITA,
        "counts": [],
        "published_at": None,
    }
    assert get(app, "/api/alerts").json() == []


def test_pages_cover_every_alert_once_even_with_equal_scores(app, queue):
    names = [f"T{n:03d}" for n in range(120)]
    add_alerts(queue, *names[:100], risk_score=0.1 + 0.2)
    add_alerts(queue, *names[100:], risk_score=0.999)
    seen, path = [], "/api/alerts?status=OPEN"
    while page := get(app, path).json():
        seen += [row["txn_id"] for row in page]
        last = page[-1]
        path = f"/api/alerts?after_score={last['risk_score']}&after_id={last['txn_id']}"
    assert seen == names[100:] + names[:100]


def test_filters(app, queue):
    add_alerts(queue, "T1")
    add_alerts(queue, "T2", severity="MEDIUM", likely_pattern=None)
    decide(app, "T1")
    found = {
        path: [row["txn_id"] for row in get(app, f"/api/alerts?{path}").json()]
        for path in ("", "status=BLOCKED", "severity=HIGH", "status=BLOCKED&pattern=device_swap")
    }
    assert list(found.values()) == [["T2"], ["T1"], [], ["T1"]]
    assert get(app, "/api/alerts?status=ALL").status_code == 422


def test_detail_shows_other_alerts_of_the_same_payer(app, queue):
    add_alerts(queue, "T1", "T2")
    add_alerts(queue, "T3", payer_customer_id="C2")
    add_alerts(queue, "T4", "T5", payer_customer_id=None)
    assert [a["txn_id"] for a in get(app, "/api/alerts/T1").json()["same_payer"]] == ["T2"]
    assert get(app, "/api/alerts/T4").json()["same_payer"] == []


# Who may do what


def test_nobody_decides_without_signing_in(app, queue, monkeypatch):
    monkeypatch.delenv("LOCAL_ANALYST", raising=False)
    add_alerts(queue, "T1")
    assert app.get("/api/alerts").status_code == 401
    assert decide(app, who="").status_code == 401
    assert stored(queue) == []


def test_another_site_cannot_decide(app, queue):
    add_alerts(queue, "T1")
    body = {"decision_id": str(uuid.uuid4()), "version": 0, "decision": "BLOCK"}
    path = "/api/alerts/T1/decisions"
    answer = app.post(path, json=body, headers={"x-forwarded-email": ANITA})
    assert answer.status_code == 403
    assert stored(queue) == []


def test_the_app_can_only_decide_through_the_rules(server, app, queue):
    add_alerts(queue, "T1")
    decide(app)
    queue.execute(f"GRANT CREATE ON DATABASE {queue.info.dbname} TO app")  # As Databricks does
    review_queue.set_up(queue, "app")
    with psycopg.connect(server.conninfo("app", queue.info.dbname), autocommit=True) as limited:
        for statement in (
            "CREATE SCHEMA mine",
            "CREATE TABLE review.mine (id int)",
            "UPDATE review.alerts SET status = 'CLEARED'",
            "DELETE FROM review.alerts",
            "INSERT INTO review.decisions VALUES (gen_random_uuid(), 'T1', 2, 'CLEAR', '', 'x')",
            "UPDATE review.decisions SET decided_by = 'someone else'",
            "DELETE FROM review.decisions",
            "TRUNCATE review.decisions CASCADE",
            "DROP TABLE review.decisions",
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                limited.execute(statement)


# Losing the database


def test_before_the_first_publish_the_app_says_so(server, queue):
    with client_for(server.conninfo("app", queue.info.dbname)) as client:
        for path in ("/api/summary", "/api/alerts", "/api/alerts/T1"):
            answer = get(client, path)
            assert (answer.status_code, answer.json()["kind"]) == (500, "not_ready")
        assert decide(client).json()["kind"] == "not_ready"
        review_queue.set_up(queue, "app")
        assert get(client, "/api/alerts").json() == []


def test_the_app_starts_and_recovers_without_a_database(server, queue):
    review_queue.set_up(queue, "app")
    add_alerts(queue, "T1")
    database = queue.info.dbname
    server.stop()
    try:
        with client_for(server.conninfo("app", database), retry_for=1) as client:
            assert client.get("/healthz").status_code == 200
            assert client.get("/").status_code == 200
            for answer in (get(client, "/api/alerts"), decide(client)):
                assert (answer.status_code, answer.json()["kind"]) == (500, "unavailable")
            server.start()
            # The pool waits a little longer after each failure, and this client gives up after 1 s
            deadline = time.monotonic() + 15
            while (answer := get(client, "/api/alerts")).status_code != 200:
                assert time.monotonic() < deadline, answer.json()
            assert len(answer.json()) == 1
    finally:
        if not server.running():
            server.start()


def test_a_sleeping_database_only_delays_the_answer(server, queue):
    review_queue.set_up(queue, "app")
    add_alerts(queue, "T1")
    with client_for(server.conninfo("app", queue.info.dbname), retry_for=15) as client:
        assert get(client, "/api/alerts").is_success
        server.stop()  # Also breaks the connection that the app still holds
        waking = threading.Timer(2, server.start)
        waking.start()
        answer = decide(client)
        waking.join()
        assert answer.json()["status"] == "BLOCKED"
        assert len(answer.json()["decisions"]) == 1


def test_a_database_that_is_switched_off_is_named_as_such(server, queue):
    """Lakebase refuses the connection with this message, which only an administrator can change."""
    review_queue.set_up(queue, "app")
    add_alerts(queue, "T1")
    off = True

    def password():
        if off:
            raise psycopg.OperationalError(
                "ERROR:  The endpoint has been disabled. Enable it using the API and retry."
            )
        return "token"

    store = Store(server.conninfo("app", queue.info.dbname), password, retry_for=15)
    with TestClient(create_app(store)) as client:
        started = time.monotonic()
        answer = decide(client)
        assert (answer.status_code, answer.json()["kind"]) == (500, "switched_off")
        assert time.monotonic() - started < 5
        off = False
        time.sleep(1)
        wait = time.monotonic() + 10
        while not (answer := decide(client)).is_success and time.monotonic() < wait:
            time.sleep(0.5)
        assert answer.json()["version"] == 1


def test_a_connection_closed_by_the_server_is_replaced(app, queue):
    add_alerts(queue, "T1")
    assert get(app, "/api/alerts").is_success
    queue.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'app'")
    assert decide(app).is_success
    assert len(stored(queue)) == 1


@pytest.mark.parametrize("moment", [b"review.decide", b"COMMIT"])
def test_a_decision_whose_answer_is_lost_is_stored_once(server, queue, moment):
    """If it gets lost before the commit, the app has to repeat it. After the commit it must not."""
    review_queue.set_up(queue, "app")
    add_alerts(queue, "T1")
    proxy = Proxy(server.port)
    with client_for(server.conninfo("app", queue.info.dbname, proxy.port)) as client:
        proxy.lose_answer_to = moment
        answer = decide(client)
    proxy.close()
    assert proxy.lost == 1
    assert (answer.status_code, answer.json()["version"]) == (200, 1)
    assert len(stored(queue)) == 1


def test_no_connection_is_held_while_nobody_uses_the_app(server, queue):
    review_queue.set_up(queue, "app")
    store = Store(server.conninfo("app", queue.info.dbname))
    assert (store.pool.min_size, store.pool.max_idle) == (0, 60)


def test_every_new_connection_asks_for_a_fresh_password(server, queue):
    review_queue.set_up(queue, "app")
    asked = []

    def password():
        asked.append(1)
        return "token"

    store = Store(server.conninfo("app", queue.info.dbname), password)
    store.open()
    try:
        store.alerts("OPEN")
        store.alerts("OPEN")
        assert len(asked) == 1
        queue.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'app'"
        )
        store.alerts("OPEN")
        assert len(asked) > 1
    finally:
        store.close()


def test_pages_carry_security_headers(app):
    page = app.get("/")
    assert "default-src 'self'" in page.headers["content-security-policy"]
    assert get(app, "/api/alerts").headers["cache-control"] == "no-store"
    assert app.get("/static/app.js").status_code == 200

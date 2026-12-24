"""Alerts to the review database and decisions back, with a real Postgres and local Spark."""

import uuid
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import Mock, create_autospec

import psycopg
import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.postgres import Endpoint, EndpointHosts, EndpointStatus, PostgresAPI

from upi_sentinel import review_queue
from upi_sentinel.config import Layout

DETAILS = """txn_id STRING, event_ts TIMESTAMP, severity STRING, risk_score DOUBLE,
    amount DECIMAL(12,2), txn_type STRING, status STRING, payer_vpa STRING, payee_vpa STRING,
    payer_customer_id STRING, payee_customer_id STRING, payee_merchant_id STRING,
    payee_category STRING, city STRING, facts ARRAY<STRING>, description STRING,
    description_by STRING, likely_pattern STRING, model_version STRING"""
ALERT = {
    "event_ts": datetime(2026, 12, 20, 18, 45, 0, 123456, tzinfo=UTC),
    "severity": "HIGH",
    "risk_score": 0.987654321,
    "amount": Decimal("48900.50"),
    "txn_type": "P2P",
    "status": "SUCCESS",
    "payer_vpa": "ravi.kumar@okbank",
    "payee_vpa": "shop.77@ybl",
    "payer_customer_id": "C1",
    "payee_customer_id": "C2",
    "payee_merchant_id": None,
    "payee_category": None,
    "city": 'Pune\t"\\N',
    "facts": ['A "quoted", fact', "₹ and {braces}"],
    "description": "First line\nsecond line",
    "description_by": "RULES",
    "likely_pattern": None,
    "model_version": "1",
}


class LocalLayout(Layout):
    """Local Spark has no catalogs, so each table is ``<catalog>_<schema>.<name>``."""

    def table(self, schema, name):
        return f"{self.catalog}_{schema}.{name}"


def alerts(spark, *names, **changes):
    rows = [{"txn_id": name} | ALERT | changes for name in names]
    return review_queue.content(spark.createDataFrame(rows, DETAILS))


def decide(queue, name, version, decision, note="note", who="anita@example.com"):
    query = "SELECT review.decide(%s, %s, %s, %s, %s, %s)"
    values = (str(uuid.uuid4()), name, version, decision, note, who)
    assert queue.execute(query, values).fetchone()[0] == "STORED"


def counts(new=0, changed=0, removed=0, kept=0):
    return {
        "new": new,
        "changed": changed,
        "removed": removed,
        "kept because of a decision": kept,
    }


@pytest.fixture
def ready(queue):
    review_queue.set_up(queue)
    return queue


# Logging in


@pytest.mark.parametrize("disabled", [True, False])
def test_the_job_switches_the_database_on_and_waits_for_it(monkeypatch, disabled):
    """With the real SDK classes, because these calls cannot be run without a workspace."""
    status = EndpointStatus(disabled=disabled, hosts=EndpointHosts(host="db.example.com"))
    client = create_autospec(WorkspaceClient, instance=True)
    client.postgres = create_autospec(PostgresAPI, instance=True)
    client.postgres.get_endpoint.return_value = Endpoint(status=status)
    client.postgres.generate_database_credential.return_value.token = "secret"
    client.current_user.me.return_value.user_name = "me@example.com"
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", lambda: client)
    monkeypatch.setattr("time.sleep", lambda _: None)
    answers = [psycopg.OperationalError("waking up"), "connected"]
    connect = Mock(side_effect=answers)
    monkeypatch.setattr(psycopg, "connect", connect)

    assert review_queue.connect("projects/p/endpoints/e", "review_test") == "connected"
    used = connect.call_args.kwargs
    assert (used["host"], used["password"], used["sslmode"]) == (
        "db.example.com",
        "secret",
        "require",
    )
    assert client.postgres.update_endpoint.call_count == disabled
    if disabled:
        _, change, mask = client.postgres.update_endpoint.call_args.args
        assert change.spec.disabled is False
        assert mask.ToJsonString() == "spec.disabled"


# Alerts to the queue


@pytest.mark.parametrize(
    ("vpa", "shown"),
    [
        ("ravi.kumar@okbank", "ra***@okbank"),
        ("abc@ybl", "ab***@ybl"),
        ("ab@ybl", "***@ybl"),
        ("a@ybl", "***@ybl"),
    ],
)
def test_addresses_are_masked(spark, vpa, shown):
    row = alerts(spark, "T1", payer_vpa=vpa).first()
    assert row.payer == shown
    assert vpa not in str(row.asDict())


def test_values_arrive_unchanged(spark, ready):
    assert review_queue.publish(alerts(spark, "T1"), ready) == counts(new=1)
    columns = "event_ts, risk_score, amount, city, facts, description, payee, payee_id, status"
    assert ready.execute(f"SELECT {columns} FROM review.alerts").fetchone() == (
        ALERT["event_ts"],
        ALERT["risk_score"],
        ALERT["amount"],
        ALERT["city"],
        ALERT["facts"],
        ALERT["description"],
        "sh***@ybl",
        "C2",
        "OPEN",
    )


def test_publishing_again_changes_nothing(spark, ready):
    rows = alerts(spark, "T1", "T2")
    assert review_queue.publish(rows, ready) == counts(new=2)
    query = "SELECT txn_id, published_at, xmin::text FROM review.alerts ORDER BY 1"
    before = ready.execute(query).fetchall()
    assert review_queue.publish(rows, ready) == counts()
    assert ready.execute(query).fetchall() == before


def test_a_new_summary_leaves_the_decision_alone(spark, ready):
    review_queue.publish(alerts(spark, "T1", "T2"), ready)
    decide(ready, "T1", 0, "BLOCK")
    changed = alerts(spark, "T1", "T2", description="By AI", description_by="AI")
    assert review_queue.publish(changed, ready) == counts(changed=2)
    query = "SELECT txn_id, description, status, version FROM review.alerts ORDER BY 1"
    assert ready.execute(query).fetchall() == [
        ("T1", "By AI", "BLOCKED", 1),
        ("T2", "By AI", "OPEN", 0),
    ]


def test_a_vanished_alert_goes_unless_someone_decided_on_it(spark, ready):
    review_queue.publish(alerts(spark, "T1", "T2", "T3"), ready)
    decide(ready, "T1", 0, "BLOCK")
    assert review_queue.publish(alerts(spark, "T3"), ready) == counts(removed=1, kept=1)
    query = "SELECT txn_id FROM review.alerts ORDER BY 1"
    assert ready.execute(query).fetchall() == [("T1",), ("T3",)]


def test_no_alerts_at_all(spark, ready):
    assert review_queue.publish(alerts(spark, "T1").where("false"), ready) == counts()


def test_a_failed_publish_leaves_the_queue_as_it_was(spark, ready):
    review_queue.publish(alerts(spark, "T1"), ready)
    broken = alerts(spark, "T1", "T2", description=None)
    with pytest.raises(Exception, match="null value"):
        review_queue.publish(broken, ready)
    query = "SELECT txn_id, description FROM review.alerts"
    assert ready.execute(query).fetchall() == [("T1", ALERT["description"])]


def test_set_up_again_keeps_everything(spark, ready):
    review_queue.publish(alerts(spark, "T1"), ready)
    decide(ready, "T1", 0, "BLOCK")
    review_queue.set_up(ready, "app")
    review_queue.set_up(ready, "app")
    assert ready.execute("SELECT status FROM review.alerts").fetchall() == [("BLOCKED",)]


# Decisions to the lakehouse


@pytest.fixture
def lakehouse(spark, tmp_path):
    layout = LocalLayout(f"cat{uuid.uuid4().hex[:8]}")
    for schema in ("silver", "gold"):
        spark.sql(f"CREATE DATABASE {layout.catalog}_{schema} LOCATION '{tmp_path / schema}'")
    rows = [
        {"txn_id": f"T{n}", "severity": "HIGH", "likely_pattern": "mule_account"}
        for n in range(1, 7)
    ]
    spark.createDataFrame(
        rows, "txn_id STRING, severity STRING, likely_pattern STRING"
    ).write.format("parquet").saveAsTable(layout.table("gold", "alert_details"))
    review_queue.prepare(spark, layout)
    yield layout
    for schema in ("gold", "silver"):
        spark.sql(f"DROP DATABASE {layout.catalog}_{schema} CASCADE")


def test_decisions_become_labels_once(spark, ready, lakehouse):
    review_queue.publish(alerts(spark, *[f"T{n}" for n in range(1, 7)]), ready)
    assert review_queue.collect(spark, lakehouse, ready) == 0
    decide(ready, "T1", 0, "BLOCK")
    decide(ready, "T2", 0, "CLEAR")
    decide(ready, "T3", 0, "ESCALATE")
    decide(ready, "T4", 0, "BLOCK")
    decide(ready, "T4", 1, "CLEAR", "₹ wrong", "ravi@example.com")
    assert review_queue.collect(spark, lakehouse, ready) == 5
    assert review_queue.collect(spark, lakehouse, ready) == 0

    labels = lakehouse.table("silver", "analyst_labels")

    def current():
        return {r.txn_id: r.is_fraud for r in spark.table(labels).collect()}

    assert current() == {"T1": True, "T2": False, "T4": False}
    assert review_queue.problems(spark, lakehouse, ready) == []

    # Settled later, reopened later, and a change of mind
    decide(ready, "T3", 1, "BLOCK")
    decide(ready, "T1", 1, "ESCALATE")
    decide(ready, "T2", 1, "BLOCK")
    assert review_queue.collect(spark, lakehouse, ready) == 3
    assert current() == {"T2": True, "T3": True, "T4": False}

    found = spark.table(lakehouse.table("gold", "review_results")).first()
    assert (found.alerts, found.reviewed, found.confirmed_fraud) == (6, 3, 2)
    assert found.confirmed_share == pytest.approx(2 / 3)


def test_times_and_text_come_back_unchanged(spark, ready, lakehouse):
    review_queue.publish(alerts(spark, "T1"), ready)
    decide(ready, "T1", 0, "ESCALATE", 'Line one\n"two" ₹')
    review_queue.collect(spark, lakehouse, ready)
    row = spark.sql(
        f"SELECT *, unix_micros(decided_at) AS us FROM {lakehouse.table('silver', 'decisions')}"
    ).first()
    note, when = ready.execute("SELECT note, decided_at FROM review.decisions").fetchone()
    assert (row.note, row.us) == (note, round(when.timestamp() * 1_000_000))


def test_what_does_not_add_up_is_reported(spark, ready, lakehouse):
    review_queue.publish(alerts(spark, "T1", "T2"), ready)
    decide(ready, "T1", 0, "BLOCK")
    review_queue.collect(spark, lakehouse, ready)
    decisions = lakehouse.table("silver", "decisions")
    spark.table(decisions).localCheckpoint().write.mode("append").saveAsTable(decisions)
    ready.execute("UPDATE review.alerts SET status = 'CLEARED'")
    found = review_queue.problems(spark, lakehouse, ready)
    assert found == [
        "a decision was copied twice",
        "2 alerts have a status that their decisions do not explain",
    ]
    ready.execute("TRUNCATE review.decisions")
    assert "the lakehouse has decisions that the queue does not" in review_queue.problems(
        spark, lakehouse, ready
    )

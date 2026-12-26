import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from upi_sentinel import checks, transforms
from upi_sentinel.config import Layout
from upi_sentinel.feeds import CUSTOMERS, FEEDS, MERCHANTS, PAYMENTS
from upi_sentinel.simulator.delivery import Window, run
from upi_sentinel.simulator.world import Config, World

LAYOUT = Layout("spark_catalog")
ARRIVED = datetime(2026, 12, 1, 12, tzinfo=UTC)

PAYMENT = {
    "txn_id": "t1",
    "event_ts": "2026-12-01T11:59:00.123Z",
    "txn_type": "PAY",
    "payer_vpa": "asha@simbank",
    "payee_vpa": "shop@simbiz",
    "payee_type": "MERCHANT",
    "amount": "250.50",
    "device_id": "dev-1",
    "city": "Pune",
    "lat": "18.52",
    "lon": "73.85",
    "status": "SUCCESS",
}
CUSTOMER = {
    "customer_id": "C1",
    "vpa": "asha@simbank",
    "name": "Asha",
    "phone": "+91-0000000000",
    "account_number": "SIM1",
    "home_city": "Pune",
    "kyc_level": "FULL",
    "version": "1",
    "updated_at": "2026-01-01T00:00:00.000Z",
}
MERCHANT = {
    "merchant_id": "M1",
    "vpa": "shop@simbiz",
    "name": "Shop",
    "category": "grocery",
    "mcc": "5411",
    "city": "Pune",
    "onboarded_at": "2025-01-01T00:00:00.000Z",
    "version": "1",
    "updated_at": "2025-01-01T00:00:00.000Z",
}
EXAMPLES = {"payments": PAYMENT, "customers": CUSTOMER, "merchants": MERCHANT}


def bronze(spark, feed, rows, arrived=ARRIVED):
    """Rows as Auto Loader delivers them: all text, NULL where a field is absent."""
    schema = f"{feed.schema_hints}, _rescued_data STRING"
    names = [*feed.fields, "_corrupt_record", "_rescued_data"]
    frame = spark.createDataFrame([tuple(r.get(n) for n in names) for r in rows], schema)
    return frame.withColumn("_ingested_at", F.lit(arrived)).withColumn("_source_file", F.lit("f"))


def check_one(spark, feed, **changes):
    [row] = transforms.check(bronze(spark, feed, [EXAMPLES[feed.name] | changes]), feed).collect()
    return row


# Typing


def test_a_good_payment_is_typed_and_passes(spark):
    row = check_one(spark, PAYMENTS)
    assert row.failed_rules == []
    assert row.amount == Decimal("250.50")
    assert row.event_ts == datetime(2026, 12, 1, 11, 59, 0, 123000)
    assert (row.lat, row.lon) == (18.52, 73.85)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("2026-12-01T10:00:00Z", datetime(2026, 12, 1, 10)),
        ("2026-12-01T10:00:00.000+05:30", datetime(2026, 12, 1, 4, 30)),
        ("2026-12-01T10:00:00", None),  # No zone, so the moment is unknown
        ("2026", None),
        ("31/02/2026 25:61", None),
        ("2026-02-30T10:00:00Z", None),
        ("", None),
        (None, None),
    ],
)
def test_timestamps(spark, text, expected):
    row = check_one(spark, PAYMENTS, event_ts=text)
    assert row.event_ts == expected
    assert ("valid_event_ts" in row.failed_rules) == (expected is None)


def test_addresses_are_compared_without_case_or_spaces(spark):
    assert check_one(spark, PAYMENTS, payer_vpa=" Asha@SimBank ").payer_vpa == "asha@simbank"
    same = check_one(spark, PAYMENTS, payer_vpa="SHOP@simbiz")
    assert same.failed_rules == ["different_parties"]


# Rules

BAD_PAYMENTS = [
    ("parseable", {"_corrupt_record": '{"txn_id": "t1", "amo'}),
    ("has_txn_id", {"txn_id": None}),
    ("has_txn_id", {"txn_id": "  "}),
    ("valid_event_ts", {"event_ts": None}),
    ("not_in_the_future", {"event_ts": "2026-12-01T12:10:01Z"}),
    ("valid_amount", {"amount": None}),
    ("valid_amount", {"amount": "N/A"}),
    ("valid_amount", {"amount": "NaN"}),
    ("valid_amount", {"amount": "0"}),
    ("valid_amount", {"amount": "0.001"}),
    ("valid_amount", {"amount": "-5"}),
    ("valid_amount", {"amount": "1000000.01"}),
    ("valid_amount", {"amount": "99999999999999"}),
    ("valid_payer", {"payer_vpa": None}),
    ("valid_payer", {"payer_vpa": "asha"}),
    ("valid_payer", {"payer_vpa": "a b@simbank"}),
    ("valid_payee", {"payee_vpa": "@simbiz"}),
    ("different_parties", {"payee_vpa": "asha@simbank"}),
    ("has_device", {"device_id": ""}),
    ("known_txn_type", {"txn_type": "REFUND"}),
    ("known_payee_type", {"payee_type": "merchant"}),
    ("known_status", {"status": None}),
    ("valid_location", {"lat": "91"}),
    ("valid_location", {"lon": "-181"}),
    ("valid_location", {"lat": None}),
    ("valid_location", {"lat": "NaN"}),
]
BAD_CUSTOMERS = [
    ("parseable", {"_corrupt_record": "{"}),
    ("has_customer_id", {"customer_id": None}),
    ("valid_vpa", {"vpa": "asha"}),
    ("known_kyc_level", {"kyc_level": "HALF"}),
    ("valid_version", {"version": "0"}),
    ("valid_version", {"version": "one"}),
    ("valid_updated_at", {"updated_at": "yesterday"}),
]
BAD_MERCHANTS = [
    ("parseable", {"_corrupt_record": "{"}),
    ("has_merchant_id", {"merchant_id": ""}),
    ("valid_vpa", {"vpa": None}),
    ("valid_onboarded_at", {"onboarded_at": None}),
    ("valid_version", {"version": None}),
    ("valid_updated_at", {"updated_at": None}),
]
CASES = (
    [(PAYMENTS, *case) for case in BAD_PAYMENTS]
    + [(CUSTOMERS, *case) for case in BAD_CUSTOMERS]
    + [(MERCHANTS, *case) for case in BAD_MERCHANTS]
)


@pytest.mark.parametrize(("feed", "rule", "changes"), CASES)
def test_each_rule_catches_its_problem(spark, feed, rule, changes):
    assert rule in check_one(spark, feed, **changes).failed_rules


def test_every_rule_has_a_failing_case():
    tested = {(feed.name, rule) for feed, rule, _ in CASES}
    assert tested == {(feed.name, rule) for feed in FEEDS for rule in feed.rules}


@pytest.mark.parametrize(
    "changes",
    [
        {"amount": "0.01"},
        {"amount": "1000000"},
        {"event_ts": "2026-12-01T12:10:00Z"},
        {"lat": None, "lon": None, "city": None},
        {"app_version": "5.2.0"},
        {"status": "FAILED"},
    ],
)
def test_unusual_but_valid_payments_pass(spark, changes):
    assert check_one(spark, PAYMENTS, **changes).failed_rules == []


def test_every_row_goes_to_exactly_one_side(spark):
    rows = [PAYMENT, PAYMENT | {"txn_id": None, "amount": "N/A"}, PAYMENT | {"status": "?"}]
    checked = transforms.check(bronze(spark, PAYMENTS, rows), PAYMENTS)
    assert transforms.valid(checked, PAYMENTS).count() == 1
    bad = transforms.quarantined(checked, PAYMENTS).collect()
    assert [r.failed_rules for r in bad] == [["has_txn_id", "valid_amount"], ["known_status"]]
    assert json.loads(bad[0].received)["amount"] == "N/A"


# Duplicates, with a real stream


def stream_through_dedup(spark, tmp_path, batches):
    """Feed (arrival time, rows) batches through the same steps the pipeline uses."""
    source, target = str(tmp_path / "in"), str(tmp_path / "out")
    schema = bronze(spark, PAYMENTS, []).schema
    for arrived, rows in batches:
        bronze(spark, PAYMENTS, rows, arrived).write.mode("append").parquet(source)
        checked = transforms.check(spark.readStream.schema(schema).parquet(source), PAYMENTS)
        stream = transforms.drop_repeats(transforms.valid(checked, PAYMENTS))
        query = (
            stream.writeStream.option("checkpointLocation", str(tmp_path / "checkpoint"))
            .trigger(availableNow=True)
            .format("parquet")
            .start(target)
        )
        query.awaitTermination()
    return sorted(r.txn_id for r in spark.read.parquet(target).collect())


def test_repeats_are_dropped_within_and_across_batches(spark, tmp_path):
    batches = [
        (ARRIVED, [PAYMENT, PAYMENT, PAYMENT | {"txn_id": "t2"}]),
        (ARRIVED + timedelta(hours=1), [PAYMENT, PAYMENT | {"txn_id": "t3"}]),
        (ARRIVED + timedelta(days=60), [PAYMENT | {"txn_id": "t4"}]),
        (ARRIVED + timedelta(days=400), [PAYMENT, PAYMENT | {"txn_id": "t4"}]),
    ]
    assert stream_through_dedup(spark, tmp_path, batches) == ["t1", "t2", "t3", "t4"]


def test_late_payments_and_old_history_are_kept(spark, tmp_path):
    late = PAYMENT | {"txn_id": "late", "event_ts": "2026-12-01T09:00:00Z"}
    history = PAYMENT | {"txn_id": "history", "event_ts": "2025-06-01T00:00:00Z"}
    batches = [
        (ARRIVED, [PAYMENT]),
        (ARRIVED + timedelta(days=10), [PAYMENT | {"txn_id": "t2"}]),
        (ARRIVED + timedelta(days=11), [late, history]),
    ]
    assert stream_through_dedup(spark, tmp_path, batches) == ["history", "late", "t1", "t2"]


def test_a_broken_copy_does_not_hide_the_good_one(spark, tmp_path):
    batches = [(ARRIVED, [PAYMENT | {"amount": "N/A"}]), (ARRIVED + timedelta(hours=1), [PAYMENT])]
    assert stream_through_dedup(spark, tmp_path, batches) == ["t1"]


# Enrichment

CHANGE = datetime(2026, 6, 1, tzinfo=UTC)


def history(spark, feed, versions):
    """An SCD2 table from (changes, valid from, valid to) versions."""
    rows = [EXAMPLES[feed.name] | changes for changes, _, _ in versions]
    typed = transforms.valid(transforms.check(bronze(spark, feed, rows), feed), feed).collect()
    schema = transforms.valid(transforms.check(bronze(spark, feed, rows), feed), feed).schema
    data = [(*r, start, end) for r, (_, start, end) in zip(typed, versions, strict=True)]
    schema = schema.add("__START_AT", "timestamp").add("__END_AT", "timestamp")
    return spark.createDataFrame(data, schema)


def enrich_one(spark, **changes):
    payments = bronze(spark, PAYMENTS, [PAYMENT | changes])
    payments = transforms.valid(transforms.check(payments, PAYMENTS), PAYMENTS)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    customers = history(
        spark,
        CUSTOMERS,
        [({}, start, CHANGE), ({"home_city": "Delhi", "version": "2"}, CHANGE, None)],
    )
    merchants = history(spark, MERCHANTS, [({}, datetime(2025, 1, 1, tzinfo=UTC), None)])
    [row] = transforms.enrich(payments, customers, merchants).collect()
    return row


@pytest.mark.parametrize(
    ("event_ts", "city"),
    [
        ("2026-05-31T23:59:59.999Z", "Pune"),
        ("2026-06-01T00:00:00.000Z", "Delhi"),  # The new version counts from its first moment
        ("2026-12-01T00:00:00.000Z", "Delhi"),
        ("2025-12-31T23:59:59.999Z", None),  # Before the first known version
    ],
)
def test_payer_details_are_those_valid_at_payment_time(spark, event_ts, city):
    assert enrich_one(spark, event_ts=event_ts).payer_home_city == city


def test_merchant_and_person_payees(spark):
    shop = enrich_one(spark)
    assert (shop.payee_merchant_id, shop.payee_mcc, shop.payee_customer_id) == ("M1", "5411", None)
    person = enrich_one(spark, payer_vpa="other@simbank", payee_vpa="asha@simbank")
    assert (person.payee_merchant_id, person.payee_customer_id) == (None, "C1")
    assert person.payer_customer_id is None


def test_unknown_parties_are_kept(spark):
    row = enrich_one(spark, payer_vpa="new@simbank", payee_vpa="unknown@simbiz")
    assert row.txn_id == "t1"
    assert (row.payer_customer_id, row.payee_customer_id, row.payee_merchant_id) == (None,) * 3


def test_enriched_payments_hold_no_phone_or_account(spark):
    assert not {"phone", "account_number", "name"} & set(enrich_one(spark).asDict())


# Reconciliation, on simulated data


@pytest.fixture(scope="module")
def lakehouse(spark, tmp_path_factory):
    """Bronze and silver built locally from one simulated day, as temporary views."""
    landing = tmp_path_factory.mktemp("landing")
    start = datetime(2026, 12, 1, tzinfo=UTC)
    manifest = run(World(Config(customers=1500)), Window(start, start + timedelta(days=1)), landing)
    frames = {}
    for feed in FEEDS:
        hints = feed.schema_hints
        raw = spark.read.schema(hints).json(str(landing / feed.name))
        raw = raw.withColumn("_ingested_at", F.lit(datetime(2026, 12, 2, 3, tzinfo=UTC)))
        frames[f"bronze_{feed.name}"] = raw.withColumn("_source_file", F.input_file_name())
    checked = transforms.check(frames["bronze_payments"], PAYMENTS)
    frames["payments"] = transforms.valid(checked, PAYMENTS).dropDuplicates(["txn_id"])
    frames["payments_quarantine"] = transforms.quarantined(checked, PAYMENTS)
    for feed in (CUSTOMERS, MERCHANTS):
        rows = transforms.valid(transforms.check(frames[f"bronze_{feed.name}"], feed), feed)
        frames[feed.name] = rows.selectExpr(
            "*",
            "updated_at AS __START_AT",
            f"lead(updated_at) OVER (PARTITION BY {feed.key} ORDER BY updated_at) AS __END_AT",
        )
    frames["payments_enriched"] = transforms.enrich(
        frames["payments"], frames["customers"], frames["merchants"]
    )
    frames["manifests"] = spark.read.json(str(landing / "manifests"))
    for name, frame in frames.items():
        frame.cache().createOrReplaceTempView(name)
    return manifest


def failed_checks(spark, **replaced):
    silver = {name: replaced.get(name, name) for name in checks.TABLES}
    bronze_name = replaced.get("bronze", "bronze_payments")
    queries = checks.table_checks(bronze_name, silver)
    queries |= checks.manifest_checks("manifests", bronze_name, silver)
    return set(checks.run(spark, LAYOUT, "silver", queries))


def test_simulated_day_reconciles_exactly(spark, lakehouse):
    assert failed_checks(spark) == set()
    assert spark.table("payments_quarantine").count() == sum(lakehouse["malformed"].values()) > 0
    unique = lakehouse["payments"] - sum(lakehouse["malformed"].values())
    assert spark.table("payments").count() == unique
    unknown = "payer_customer_id IS NULL OR coalesce(payee_customer_id, payee_merchant_id) IS NULL"
    assert spark.table("payments_enriched").where(unknown).count() == 0


@pytest.mark.parametrize(
    ("damage", "expected"),
    [
        (
            {"payments": "SELECT * FROM payments LIMIT 100"},
            {"no payment is lost", "enrichment keeps every payment once"},
        ),
        (
            {"payments": "SELECT * FROM payments UNION ALL (SELECT * FROM payments LIMIT 1)"},
            {"each payment appears once", "enrichment keeps every payment once"},
        ),
        (
            {"payments_enriched": "SELECT * FROM payments_enriched UNION ALL "
             "(SELECT * FROM payments_enriched LIMIT 1)"},
            {"enrichment keeps every payment once"},
        ),
        (
            {"payments_quarantine": "SELECT * FROM payments_quarantine WHERE false"},
            {"no payment is lost", "quarantine has exactly the malformed rows"},
        ),
        (
            {"bronze": "SELECT * FROM bronze_payments LIMIT 100"},
            {"bronze has every row the simulator wrote"},
        ),
        (
            {"customers": "SELECT * EXCEPT (__END_AT), NULL::timestamp AS __END_AT FROM customers"},
            {"customers have one current version", "customers history has no gap or overlap"},
        ),
        (
            {"merchants": "SELECT * EXCEPT (__END_AT), now() AS __END_AT FROM merchants"},
            {"merchants have one current version", "merchants history has no gap or overlap"},
        ),
    ],
)  # fmt: skip
def test_checks_notice_damage(spark, lakehouse, damage, expected):
    [(name, query)] = damage.items()
    spark.sql(query).createOrReplaceTempView("damaged")
    assert failed_checks(spark, **{name: "damaged"}) == expected

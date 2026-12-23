"""The feature stream, run for real, against the separate batch calculation."""

import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from upi_sentinel import batch_features, streaming

SCHEMA = (
    "txn_id STRING, event_ts TIMESTAMP, txn_type STRING, payer_vpa STRING, payee_vpa STRING, "
    "payee_type STRING, amount DECIMAL(12,2), device_id STRING, city STRING, lat DOUBLE, "
    "lon DOUBLE, status STRING, payer_home_city STRING, payer_kyc_level STRING, "
    "payee_onboarded_at TIMESTAMP, _ingested_at TIMESTAMP"
)
START = datetime(2026, 12, 1, tzinfo=UTC)
FEATURES = list(streaming.FEATURES)


def payment(name, minutes=0.0, payer="a@bank", payee="shop@biz", **changes):
    row = {
        "txn_id": name,
        "event_ts": START + timedelta(minutes=minutes),
        "txn_type": "PAY",
        "payer_vpa": payer,
        "payee_vpa": payee,
        "payee_type": "MERCHANT" if payee.endswith("@biz") else "PERSON",
        "amount": 100,
        "device_id": "d1",
        "city": "Pune",
        "lat": 18.5,
        "lon": 73.8,
        "status": "SUCCESS",
        "payer_home_city": "Pune",
        "payer_kyc_level": "FULL",
        "payee_onboarded_at": START - timedelta(days=100) if payee.endswith("@biz") else None,
    } | changes
    return row | {"amount": Decimal(str(row["amount"]))}


@pytest.fixture
def stream(spark, tmp_path):
    """Feed lists of payments in as separate micro-batches, then return all rows that came out."""
    source, runs = tmp_path / "source", iter(range(1000))

    def start(function, folder, out):
        frame = spark.readStream.schema(folder[1]).parquet(str(folder[0]))
        return (
            function(frame)
            .writeStream.format("parquet")
            .option("checkpointLocation", f"{out}_checkpoint")
            .trigger(availableNow=True)
            .start(str(out))
            .awaitTermination()
        )

    def feed(*batches):
        for batch in batches:
            arrived = START + timedelta(days=100, minutes=next(runs))
            rows = [tuple((r | {"_ingested_at": arrived}).values()) for r in batch]
            spark.createDataFrame(rows, SCHEMA).coalesce(1).write.mode("append").parquet(
                str(source)
            )
            schema = spark.read.schema(SCHEMA).parquet(str(source)).schema
            middle, final = tmp_path / "payee", tmp_path / "features"
            start(
                lambda df: streaming.add_payee_features(streaming.prepare(df)),
                (source, schema),
                middle,
            )
            start(
                streaming.add_payer_features,
                (middle, spark.read.parquet(str(middle)).schema),
                final,
            )
        return spark.read.parquet(str(final)), spark.read.parquet(str(source))

    return feed


def compare(spark, streamed, source):
    batch = batch_features.compute(spark, source)
    return batch_features.differences(spark, streamed, batch, FEATURES).collect()


def random_payments(seed, count):
    """Few accounts and round times, so windows overlap and boundaries are hit exactly."""
    rng = random.Random(seed)
    people = [f"{x}@bank" for x in "abcd"]
    rows = []
    for i in range(count):
        payer = rng.choice(people)
        payee = rng.choice([p for p in people if p != payer] + ["shop@biz", "mall@biz"])
        placed = rng.random() < 0.85
        rows.append(
            payment(
                f"t{i:04}",
                rng.choice([0, 1, 2, 5, 30, 59, 60, 61, 300, 360, 361]) + 1440 * rng.randrange(40),
                payer,
                payee,
                amount=rng.choice([10, 99.5, 5000]),
                device_id=rng.choice(["d1", "d1", "d2"]),
                lat=rng.uniform(8, 30) if placed else None,
                lon=rng.uniform(70, 90) if placed else None,
                status=rng.choice(["SUCCESS", "SUCCESS", "FAILED"]),
                txn_type=rng.choice(["PAY", "COLLECT"]),
            )
        )
    return rows


def test_stream_equals_batch_in_one_load_whatever_the_row_order(spark, stream):
    rows = random_payments(1, 600)
    streamed, source = stream(rows)
    assert streamed.count() == 600
    assert compare(spark, streamed, source) == []


def test_stream_equals_batch_over_many_batches(spark, stream):
    rows = sorted(random_payments(2, 600), key=lambda r: r["event_ts"])
    cuts = [0, 1, 150, 400, 600]
    streamed, source = stream(*[rows[a:b] for a, b in zip(cuts, cuts[1:], strict=False)])
    # Equal times can be split between two batches, which no strict-before window can see
    assert compare(spark, streamed, source) == []


def test_only_late_arrivals_make_a_difference(spark, stream):
    rows = random_payments(3, 400)  # Not sorted, so every batch is late for the others
    streamed, source = stream(rows[:200], rows[200:])
    found = compare(spark, streamed, source)
    assert found and all(row.reason for row in found)


def test_a_late_payment_sees_earlier_ones_and_changes_nothing_already_scored(spark, stream):
    streamed, _ = stream(
        [payment("t1", 0), payment("t3", 4)],
        [payment("t2", 2)],
        [payment("t4", 5)],
    )
    counts = dict(streamed.select("txn_id", "sent_5m").collect())
    assert counts == {"t1": 0, "t3": 1, "t2": 1, "t4": 3}


def test_history_loaded_after_newer_payments_uses_its_own_past(spark, stream):
    streamed, _ = stream(
        [payment("new", 60 * 24 * 60)],
        [payment("old1", 0), payment("old2", 1)],
        [payment("new2", 60 * 24 * 60 + 1)],
    )
    counts = dict(streamed.select("txn_id", "sent_30d").collect())
    assert counts == {"new": 0, "old1": 0, "old2": 1, "new2": 1}


def test_money_received_is_visible_when_it_is_sent_on(spark, stream):
    fan_in = [payment(f"in{i}", i, f"p{i}@bank", "mule@bank", amount=500) for i in range(6)]
    streamed, _ = stream(fan_in, [payment("out", 90, "mule@bank", "x@bank", amount=2900)])
    out = streamed.where(F.col("txn_id") == "out").first()
    assert (out.got_payers_6h, out.got_amount_6h) == (6, 3000.0)
    assert streamed.count() == 7  # Copies sent to the payee never come out


def test_state_forgets_what_no_window_can_reach(spark, stream, tmp_path):
    stream([payment("t1", 0)], [payment("t2", 60 * 24 * 40)])
    state = (
        spark.read.format("statestore")
        .option("stateVarName", "sent")
        .load(str(tmp_path / "features_checkpoint"))
    )
    assert state.count() == 1


def test_no_new_data_gives_no_new_rows(spark, stream):
    streamed, _ = stream([payment("t1")], [])
    assert streamed.count() == 1

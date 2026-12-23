from datetime import UTC, datetime, timedelta

import pytest

from upi_sentinel import latency


def test_steps_add_up_and_late_deliveries_are_apart(spark, tmp_path):
    made = datetime(2026, 12, 1, 10, tzinfo=UTC)
    landing = tmp_path / "payments"
    landing.mkdir()
    (landing / "p1.jsonl").write_text("x")
    landed = datetime.fromtimestamp((landing / "p1.jsonl").stat().st_mtime, UTC)
    rows = [("t1", landed - timedelta(seconds=5)), ("t2", landed - timedelta(minutes=30))]
    scores, payments = f"parquet.`{tmp_path}/scores`", f"parquet.`{tmp_path}/silver`"
    (
        spark.createDataFrame(
            [
                (t, at, landed + timedelta(seconds=1), landed + timedelta(seconds=2))
                for t, at in rows
            ],
            "txn_id STRING, event_ts TIMESTAMP, _ingested_at TIMESTAMP, scored_at TIMESTAMP",
        )
        .coalesce(1)
        .write.parquet(f"{tmp_path}/scores")
    )
    old = ("old", made - timedelta(days=900))
    spark.createDataFrame(
        [(t, at, "dbfs:/x/p1.jsonl") for t, at in [*rows, old]],
        "txn_id STRING, event_ts TIMESTAMP, _source_file STRING",
    ).write.parquet(f"{tmp_path}/silver")

    since = "2026-01-01T00:00:00"
    # The commit of an earlier batch, this batch, and a later one
    times = [(landed + timedelta(seconds=n),) for n in (1, 4, 60)]
    committed = spark.createDataFrame(times, "timestamp TIMESTAMP")
    on_time, late = latency.measure(spark, scores, committed, payments, str(tmp_path), since)
    assert (on_time.delivery, on_time.payments) == ("on time", 1)
    assert (late.delivery, late.payments) == ("delivered late", 1)
    assert on_time.payment_to_file[0] == pytest.approx(5, abs=0.1)
    assert on_time.file_to_bronze[0] == pytest.approx(1, abs=0.1)
    assert on_time.payment_to_score[0] == pytest.approx(9, abs=0.1)
    assert on_time.file_to_score[0] == pytest.approx(4, abs=0.1)
    # The old payment has no score either, but was made before the measurement
    assert latency.unscored(spark, scores, payments, since) == 0
    assert latency.unscored(spark, scores, payments, "2020-01-01T00:00:00") == 1


def test_waiting_ends_when_all_are_scored_or_time_is_up():
    left = iter([3, 1, 0])
    latency.wait_until_scored(lambda: next(left), limit=5, pause=0)
    assert next(left, "all used") == "all used"
    with pytest.raises(SystemExit, match="2 payments still have no score"):
        latency.wait_until_scored(lambda: 2, limit=0, pause=0)

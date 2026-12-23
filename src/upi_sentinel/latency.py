"""Measure the time from payment to score, for payments made since a moment.

"Visible" is when the file with the score was written, so it includes the time to save the result.
Payments that the simulator delivers late on purpose are reported apart from the others.
"""

import argparse
import time

from pyspark.sql import SparkSession

from .config import Layout

LATE_SECONDS = 60
MAX_WAIT_SECONDS = 600


def measure(spark: SparkSession, scores: str, payments: str, landing: str, since: str) -> list:
    (
        spark.read.format("binaryFile")
        .load(f"{landing}/payments/")
        .select("path", "modificationTime")
        .createOrReplaceTempView("landed_files")
    )
    percentiles = "array(0.5, 0.95, 0.99)"
    return spark.sql(f"""
        WITH steps AS (
          SELECT s.event_ts, f.modificationTime AS landed, s._ingested_at AS ingested,
                 s.scored_at, s._metadata.file_modification_time AS visible
          FROM {scores} s
          JOIN {payments} p ON p.txn_id = s.txn_id
          JOIN landed_files f
            ON regexp_extract(f.path, '[^/]+$', 0) = regexp_extract(p._source_file, '[^/]+$', 0)
          WHERE s.event_ts >= '{since}'),
        seconds AS (
          SELECT timestampdiff(MILLISECOND, event_ts, landed) / 1000D AS to_land,
                 timestampdiff(MILLISECOND, landed, ingested) / 1000D AS to_ingest,
                 timestampdiff(MILLISECOND, ingested, visible) / 1000D AS to_score,
                 timestampdiff(MILLISECOND, landed, visible) / 1000D AS pipeline,
                 timestampdiff(MILLISECOND, event_ts, visible) / 1000D AS total
          FROM steps)
        SELECT if(to_land > {LATE_SECONDS}, 'delivered late', 'on time') AS delivery,
               count(*) AS payments,
               percentile(to_land, {percentiles}) AS payment_to_file,
               percentile(to_ingest, {percentiles}) AS file_to_bronze,
               percentile(to_score, {percentiles}) AS bronze_to_score,
               percentile(pipeline, {percentiles}) AS file_to_score,
               percentile(total, {percentiles}) AS payment_to_score
        FROM seconds GROUP BY 1 ORDER BY 1 DESC""").collect()


def unscored(spark: SparkSession, scores: str, payments: str, since: str) -> int:
    """Payments that would otherwise be missing from the result without a word."""
    return spark.sql(f"""
        SELECT count(*) FROM {payments} p
        WHERE event_ts >= '{since}'
          AND NOT EXISTS (SELECT 1 FROM {scores} s WHERE s.txn_id = p.txn_id)""").first()[0]


def wait_until_scored(count_unscored, limit: float = MAX_WAIT_SECONDS, pause: float = 15) -> None:
    """Scores follow the last payment by a while. Without them the figures would look too good."""
    deadline = time.monotonic() + limit
    while missing := count_unscored():
        if time.monotonic() >= deadline:
            raise SystemExit(f"{missing} payments still have no score after {limit:.0f} seconds")
        time.sleep(pause)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="measure_latency", description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--since", required=True, help="UTC time, such as 2026-12-23T10:00:00")
    args = parser.parse_args(argv)
    layout = Layout(args.catalog)
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    scores, payments = (layout.table("silver", n) for n in ("payment_scores", "payments"))
    wait_until_scored(lambda: unscored(spark, scores, payments, args.since))
    found = measure(spark, scores, payments, layout.landing_path, args.since)
    if not found:
        raise SystemExit(f"No payments were made since {args.since}")
    print("Seconds at the 50th, 95th and 99th percentile")
    for row in found:
        print(f"\n{row.delivery}: {row.payments} payments")
        for step in list(row.asDict())[2:]:
            print(f"  {step:18s}" + "".join(f"{value:9.1f}" for value in row[step]))

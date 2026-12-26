"""Reconcile bronze, silver and the simulator's manifests. Fails if any row is unaccounted for.

Each check is a query that returns the number of problems, so 0 means it passed.
"""

import argparse
from datetime import UTC, datetime

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession

from .config import Layout
from .feeds import CUSTOMERS, MERCHANTS

RESULTS = "check_results"
RESULTS_SCHEMA = "suite STRING, name STRING, problems BIGINT, checked_at TIMESTAMP"
TABLES = ["payments", "payments_quarantine", "payments_enriched", "customers", "merchants"]


def table_checks(bronze: str, silver: dict[str, str]) -> dict[str, str]:
    checks = {
        "no payment is lost": f"""
            SELECT count(DISTINCT trim(b.txn_id)) FROM {bronze} b
            WHERE trim(b.txn_id) <> ''
              AND NOT EXISTS (SELECT 1 FROM {silver["payments"]} s WHERE s.txn_id = trim(b.txn_id))
              AND NOT EXISTS (SELECT 1 FROM {silver["payments_quarantine"]} q
                              WHERE q.txn_id = trim(b.txn_id))""",
        "each payment appears once": f"""
            SELECT count(*) - count(DISTINCT txn_id) FROM {silver["payments"]}""",
        "enrichment keeps every payment once": f"""
            SELECT count(*) FROM (
              SELECT txn_id FROM (
                SELECT txn_id, 1 AS n FROM {silver["payments"]}
                UNION ALL SELECT txn_id, -1 FROM {silver["payments_enriched"]})
              GROUP BY txn_id HAVING sum(n) <> 0)""",
    }
    for feed in (CUSTOMERS, MERCHANTS):
        table, key = silver[feed.name], feed.key
        checks[f"{feed.name} have one current version"] = f"""
            SELECT count(*) FROM (
              SELECT {key} FROM {table} GROUP BY {key}
              HAVING count_if(__END_AT IS NULL) <> 1)"""
        checks[f"{feed.name} history has no gap or overlap"] = f"""
            SELECT count(*) FROM (
              SELECT __END_AT,
                     lead(__START_AT) OVER (PARTITION BY {key} ORDER BY __START_AT) AS next_start
              FROM {table})
            WHERE NOT (__END_AT <=> next_start)"""
    return checks


def manifest_checks(manifests: str, bronze: str, silver: dict[str, str]) -> dict[str, str]:
    """Compare each simulator run with the rows from its own files."""

    def compare(expected: str, table: str) -> str:
        return f"""
            WITH runs AS (
              SELECT date_format(to_timestamp(window_start), "yyyyMMdd'T'HHmmss'Z'") AS run,
                     {expected} AS expected
              FROM {manifests}),
            loaded AS (
              SELECT regexp_extract(_source_file, 'payments-([0-9TZ]+)-', 1) AS run,
                     count(*) AS actual
              FROM {table} GROUP BY 1)
            SELECT coalesce(sum(abs(expected - coalesce(actual, 0))), 0)
            FROM runs LEFT JOIN loaded USING (run)"""

    kinds = ["amount_not_a_number", "amount_negative", "payer_missing", "bad_timestamp"]
    malformed = " + ".join(f"malformed.{kind}" for kind in kinds)
    return {
        "bronze has every row the simulator wrote": compare("payment_rows_written", bronze),
        "quarantine has exactly the malformed rows": compare(
            malformed, silver["payments_quarantine"]
        ),
    }


def run(spark: SparkSession, layout: Layout, suite: str, checks: dict[str, str]) -> dict[str, int]:
    """Print one line for each check and return the failed ones with their problem counts.

    All results are kept in ``ops.check_results``, for the monitoring dashboard.
    """
    results = {}
    for name, query in checks.items():
        problems = results[name] = int(spark.sql(query).first()[0])
        print(f"{'PASS' if problems == 0 else 'FAIL'}  {name}" + f" ({problems})" * bool(problems))
    table, now = layout.table("ops", RESULTS), datetime.now(UTC)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({RESULTS_SCHEMA})")
    rows = [(suite, name, problems, now) for name, problems in results.items()]
    spark.createDataFrame(rows, RESULTS_SCHEMA).write.mode("append").saveAsTable(table)
    return {name: problems for name, problems in results.items() if problems}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="check_silver", description=__doc__)
    parser.add_argument("--catalog", required=True)
    layout = Layout(parser.parse_args(argv).catalog)
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    bronze = layout.table("bronze", "payments")
    silver = {name: layout.table("silver", name) for name in TABLES}
    checks = table_checks(bronze, silver)
    try:
        spark.read.json(f"{layout.landing_path}/manifests/").createOrReplaceTempView("manifests")
        checks |= manifest_checks("manifests", bronze, silver)
    except AnalysisException:
        print("SKIP  no simulator manifests in the landing volume")
    if failed := run(spark, layout, "silver", checks):
        raise SystemExit(f"{len(failed)} checks failed: {', '.join(failed)}")

"""The figures behind the data quality part of the monitoring dashboard, as views in ``ops``.

Cost and run history are not here. Only an account admin may read those system tables, and a view
would need an owner who can. The dashboard asks them directly, with the rights of whoever looks.
"""

from pyspark.sql import SparkSession

from .checks import RESULTS
from .config import Layout

VIEWS = ["deployment", "feed_quality", "rejected_rows", "payment_totals", "latest_checks"]


def views(layout: Layout, target: str) -> dict[str, str]:
    def silver(name: str) -> str:
        return layout.table("silver", name)

    def bronze(name: str) -> str:
        return layout.table("bronze", name)

    feeds = ["payments", "customers", "merchants"]
    received = " UNION ALL ".join(
        f"SELECT '{f}' AS feed, date(_ingested_at) AS day, 1 AS received, 0 AS rejected "
        f"FROM {bronze(f)} UNION ALL "
        f"SELECT '{f}', date(_ingested_at), 0, 1 FROM {silver(f'{f}_quarantine')}"
        for f in feeds
    )
    rejected = " UNION ALL ".join(
        f"SELECT '{f}' AS feed, date(_ingested_at) AS day, explode(failed_rules) AS rule "
        f"FROM {silver(f'{f}_quarantine')}"
        for f in feeds
    )
    return {
        # The names of this target's jobs end with it
        "deployment": f"SELECT '{target}' AS target",
        "feed_quality": f"""
            SELECT feed, day, sum(received) AS received, sum(rejected) AS rejected
            FROM ({received}) GROUP BY ALL""",
        # A row can break several rules, so these do not add up to the rejected rows
        "rejected_rows": f"""
            SELECT feed, day, rule, count(*) AS rows FROM ({rejected}) GROUP BY ALL""",
        # A repeat is a valid payment that had already arrived
        "payment_totals": f"""
            SELECT r.received, r.rejected, r.received - r.rejected - p.payments AS repeats,
                   p.payments, p.newest_payment, r.last_arrival
            FROM (SELECT (SELECT count(*) FROM {bronze("payments")}) AS received,
                         (SELECT count(*) FROM {silver("payments_quarantine")}) AS rejected,
                         (SELECT max(_ingested_at) FROM {bronze("payments")}) AS last_arrival) r
            CROSS JOIN (SELECT count(*) AS payments, max(event_ts) AS newest_payment
                        FROM {silver("payments")}) p""",
        # Only the last run of each suite, or a check on a dropped table would stay failed for ever
        "latest_checks": f"""
            SELECT suite, name, problems, checked_at FROM {layout.table("ops", RESULTS)}
            QUALIFY checked_at = max(checked_at) OVER (PARTITION BY suite)""",
    }


def create(spark: SparkSession, layout: Layout, target: str) -> None:
    for name, query in views(layout, target).items():
        spark.sql(f"CREATE OR REPLACE VIEW {layout.table('ops', name)} AS {query}")


def checks(layout: Layout) -> dict[str, str]:
    """The dashboard must show what the tables hold, counted here in another way."""

    def shown(view: str, value: str, where: str = "true") -> str:
        return f"(SELECT {value} FROM {layout.table('ops', view)} WHERE {where})"

    def same(first: str, second: str) -> str:
        return f"SELECT int(NOT ({first} <=> {second}))"

    payments = layout.table("bronze", "payments")
    quarantine = layout.table("silver", "payments_quarantine")
    feed = "feed = 'payments'"
    return {
        "received payments match bronze": same(
            shown("feed_quality", "sum(received)", feed), f"(SELECT count(*) FROM {payments})"
        ),
        "rejected payments match quarantine": same(
            shown("feed_quality", "sum(rejected)", feed), f"(SELECT count(*) FROM {quarantine})"
        ),
        # Each arrival after the first, counted from the payments themselves
        "repeats match the payments that arrived again": same(
            shown("payment_totals", "repeats"),
            f"""(SELECT count(*) - count(DISTINCT trim(txn_id)) FROM {payments} b
                 WHERE NOT EXISTS (SELECT 1 FROM {quarantine} q
                   WHERE q.txn_id <=> trim(b.txn_id) AND q._source_file = b._source_file))""",
        ),
    }

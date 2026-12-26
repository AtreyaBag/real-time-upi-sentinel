"""Compare what the monitoring dashboard shows with the tables behind it, counted another way.

Usage: dashboard.py CATALOG TARGET DASHBOARD_FILE. Needs somebody who may read the system tables.
"""

import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession

catalog, target, file = sys.argv[1:]
spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"USE CATALOG {catalog}")
spark.sql("USE SCHEMA ops")
failures = []


def compare(name, shown, query):
    counted = spark.sql(query).first()[0]
    same = abs(float(shown or 0) - float(counted or 0)) < 0.001
    print(f"{'PASS' if same else 'FAIL'}  {name}: dashboard {shown}, tables {counted}", flush=True)
    if not same:
        failures.append(name)


for dataset in json.loads(Path(file).read_text())["datasets"]:
    frame = spark.sql("".join(dataset["queryLines"]))
    frame.createOrReplaceTempView(dataset["name"])
    print(f"INFO  {dataset['name']}: {frame.count()} rows")


def shown(expression, where="true", dataset="usage"):
    return spark.sql(f"SELECT {expression} FROM {dataset} WHERE {where}").first()[0]


RECENT = "current_date() - INTERVAL 30 DAYS"
compare(
    "DBUs",
    shown("sum(dbus)"),
    f"""SELECT sum(usage_quantity) FROM system.billing.usage
        WHERE usage_unit = 'DBU' AND usage_date >= {RECENT}""",
)
compare("usage without a price", shown("count(*)", "list_price IS NULL"), "SELECT 0")
# Priced record by record with a subquery, so a join that doubles rows would show
compare(
    "list price",
    shown("sum(list_price)"),
    f"""SELECT sum(usage_quantity * (
          SELECT max(p.pricing.default) FROM system.billing.list_prices p
          WHERE p.sku_name = u.sku_name AND p.cloud = u.cloud AND p.usage_unit = u.usage_unit
            AND u.usage_end_time >= p.price_start_time
            AND u.usage_end_time < coalesce(p.price_end_time, TIMESTAMP '2999-01-01')))
        FROM system.billing.usage u WHERE usage_date >= {RECENT}""",
)
for kind, timeline, names, key, run in (
    ("Job", "job_run_timeline", "jobs", "job_id", "run_id"),
    ("Pipeline", "pipeline_update_timeline", "pipelines", "pipeline_id", "update_id"),
):
    ours = f"""
        FROM system.lakeflow.{timeline} WHERE period_start_time >= {RECENT} AND {key} IN (
          SELECT {key} FROM system.lakeflow.{names} WHERE name LIKE 'upi-sentinel-%-{target}')"""
    compare(
        f"{kind} runs",
        shown("count(run_id)", f"kind = '{kind}'", "runs"),
        f"SELECT count(DISTINCT {run}) {ours}",
    )
    compare(
        f"{kind} runs that failed",
        shown("sum(failed)", f"kind = '{kind}'", "runs"),
        # A run that was tried again counts with its last result
        f"""SELECT count_if(result_state NOT IN ('SUCCEEDED', 'COMPLETED', 'CANCELLED', 'CANCELED',
                                                'SKIPPED'))
            FROM (SELECT result_state, row_number() OVER (
                    PARTITION BY {run} ORDER BY period_end_time DESC) AS n
                  {ours} AND result_state IS NOT NULL)
            WHERE n = 1""",
    )
    # Some attempts overlap in the timeline, so their minutes must not be added up
    compare(
        f"{kind} runs, longest in minutes",
        shown("max(minutes)", f"kind = '{kind}'", "runs"),
        f"""SELECT max(timestampdiff(MICROSECOND, start, end)) / 60000000
            FROM (SELECT min(period_start_time) AS start, max(period_end_time) AS end
                  {ours} GROUP BY {run})""",
    )
bronze, quarantine = f"{catalog}.bronze.payments", f"{catalog}.silver.payments_quarantine"
for name, column, query in (
    ("payments received", "received", f"SELECT count(*) FROM {bronze}"),
    ("payments rejected", "rejected", f"SELECT count(*) FROM {quarantine}"),
    ("payments stored", "payments", f"SELECT count(*) FROM {catalog}.silver.payments"),
):
    compare(name, shown(f"sum({column})", dataset="totals"), query)
compare(
    "broken rules",
    shown("sum(rows)", "feed = 'payments'", "rules"),
    f"SELECT sum(size(failed_rules)) FROM {quarantine}",
)
compare(
    "checks",
    shown("count(*)", dataset="checks"),
    """SELECT count(*) FROM check_results JOIN
         (SELECT suite, max(checked_at) AS checked_at FROM check_results GROUP BY suite)
       USING (suite, checked_at)""",
)
if failures:
    raise SystemExit(f"{len(failures)} figures are wrong: {', '.join(failures)}")

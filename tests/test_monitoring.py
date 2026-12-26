"""The figures on the monitoring dashboard."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from upi_sentinel import checks, monitoring
from upi_sentinel.config import Layout

DASHBOARD = json.loads(
    (Path(__file__).parents[1] / "dashboards" / "monitoring.lvdash.json").read_text()
)
SQL = {d["name"]: "".join(d["queryLines"]) for d in DASHBOARD["datasets"]}
WIDGETS = [item for page in DASHBOARD["pages"] for item in page["layout"]]
LAYOUT = Layout("spark_catalog")
DAY = datetime(2026, 12, 1, 12, tzinfo=UTC)
RAW = "txn_id STRING, _ingested_at TIMESTAMP, _source_file STRING"


@pytest.fixture
def lake(spark, tmp_path):
    for schema in ("bronze", "silver"):
        spark.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        spark.sql(f"CREATE SCHEMA {schema} LOCATION '{tmp_path / schema}'")
    spark.sql("DROP TABLE IF EXISTS ops.check_results")

    def save(name, rows, schema):
        spark.createDataFrame(rows, schema).write.mode("overwrite").saveAsTable(name)

    later = DAY + timedelta(days=1)
    # Two good payments of which one came three times, and three broken ones, one without an id
    arrivals = [("a", DAY, "1"), (" a ", DAY, "1"), ("a", later, "2"), ("b", later, "2")]
    broken = [("x", DAY, "1"), (None, later, "2"), ("a", later, "3")]
    save("bronze.payments", arrivals + broken, RAW)
    save(
        "silver.payments_quarantine",
        [
            (*row, ["has_txn_id", "valid_amount"] if i else ["valid_amount"])
            for i, row in enumerate(broken)
        ],
        f"{RAW}, failed_rules ARRAY<STRING>",
    )
    save("silver.payments", [("a", DAY), ("b", later)], "txn_id STRING, event_ts TIMESTAMP")
    for feed in ("customers", "merchants"):
        save(f"bronze.{feed}", [("c", DAY, "1")], RAW)
        save(f"silver.{feed}_quarantine", [], f"{RAW}, failed_rules ARRAY<STRING>")
    return save


def failed(spark):
    return set(checks.run(spark, LAYOUT, "monitoring", monitoring.checks(LAYOUT)))


def dataset(spark, name):
    spark.sql("USE ops")
    try:
        return spark.sql(SQL[name]).collect()
    finally:
        spark.sql("USE default")


def test_dashboard_figures_match_the_tables(spark, lake):
    first = {"fine": "SELECT 0", "broken": "SELECT 1", "about a dropped table": "SELECT 1"}
    checks.run(spark, LAYOUT, "silver", first)
    checks.run(spark, LAYOUT, "silver", {"fine": "SELECT 0", "broken": "SELECT 7"})
    monitoring.create(spark, LAYOUT, "dev")
    assert failed(spark) == set()
    [totals] = dataset(spark, "totals")
    assert (totals.received, totals.rejected, totals.repeats, totals.payments) == (7, 3, 2, 2)
    assert totals.rejected_share == pytest.approx(3 / 7)
    rules = {(r.feed, r.rule): r.rows for r in dataset(spark, "rules")}
    assert rules == {("payments", "valid amount"): 3, ("payments", "has txn id"): 2}
    rows = {(r.feed, r.day.day, r.outcome): r.rows for r in dataset(spark, "feeds")}
    assert rows["payments", 1, "Accepted"] == 2 and rows["payments", 2, "Rejected"] == 2
    assert rows["customers", 1, "Rejected"] == 0
    worst, *_ = shown = dataset(spark, "checks")
    # Only the latest run of a suite counts, and a failed check comes first
    assert (worst.name, worst.problems, worst.result) == ("broken", 7, "Failed")
    assert len(shown) == 2 + len(monitoring.checks(LAYOUT))


def test_a_wrong_figure_is_found(spark, lake):
    checks.run(spark, LAYOUT, "silver", {"x": "SELECT 0"})
    monitoring.create(spark, LAYOUT, "dev")
    # A payment that vanished from silver looks like one more repeat
    lake("silver.payments", [("a", DAY)], "txn_id STRING, event_ts TIMESTAMP")
    assert failed(spark) == {"repeats match the payments that arrived again"}


def test_dashboard_works_before_the_first_payment(spark, lake):
    lake("bronze.payments", [], RAW)
    lake("silver.payments_quarantine", [], f"{RAW}, failed_rules ARRAY<STRING>")
    lake("silver.payments", [], "txn_id STRING, event_ts TIMESTAMP")
    checks.run(spark, LAYOUT, "silver", {"x": "SELECT 0"})
    monitoring.create(spark, LAYOUT, "dev")
    assert failed(spark) <= {"received payments match bronze", "rejected payments match quarantine"}
    [totals] = dataset(spark, "totals")
    assert (totals.received, totals.rejected_share, totals.last_arrival) == (0, None, None)


# The dashboard file


def test_every_widget_shows_fields_that_it_asks_for():
    for item in WIDGETS:
        widget = item["widget"]
        if "spec" not in widget:
            continue
        [query] = [q["query"] for q in widget["queries"]]
        assert query["datasetName"] in SQL
        asked = {field["name"] for field in query["fields"]}
        text = json.dumps(widget["spec"]["encodings"])
        used = {part.split('"')[0] for part in text.split('"fieldName": "')[1:]}
        assert used == asked, widget["name"]


def test_every_field_exists_in_its_dataset(spark, lake):
    checks.run(spark, LAYOUT, "silver", {"x": "SELECT 0"})
    monitoring.create(spark, LAYOUT, "dev")
    spark.sql("USE ops")
    columns = {n: spark.sql(SQL[n]).columns for n in ("feeds", "rules", "totals", "checks")}
    spark.sql("USE default")
    for item in WIDGETS:
        for query in item["widget"].get("queries", []):
            known = columns.get(query["query"]["datasetName"])
            for field in query["query"]["fields"]:
                name = field["expression"].split("`")[1]
                assert known is None or name in known, (item["widget"]["name"], name)


def test_widgets_fill_the_page_without_overlap():
    for page in DASHBOARD["pages"]:
        cells = []
        for item in page["layout"]:
            p = item["position"]
            cells += [
                (x, y)
                for x in range(p["x"], p["x"] + p["width"])
                for y in range(p["y"], p["y"] + p["height"])
            ]
        height = max(y for _, y in cells) + 1
        assert len(cells) == len(set(cells)) == 12 * height, page["name"]


def test_no_query_names_a_catalog():
    """The same file is used in every target."""
    assert not any("upi_sentinel" in sql for sql in SQL.values())


def test_a_run_is_shown_once_with_its_last_result(spark):
    """The timeline has a row for each hour of a run, and for each attempt."""
    start = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=3)

    def at(minutes):
        return start + timedelta(minutes=minutes)

    timeline = "id STRING, run STRING, start TIMESTAMP, end TIMESTAMP, state STRING"
    rows = [
        ("job", "past an hour", at(0), at(60), None),
        ("job", "past an hour", at(60), at(70), "SUCCEEDED"),
        ("job", "tried twice", at(80), at(93), "ERROR"),
        ("job", "tried twice", at(80), at(99), "SUCCEEDED"),
        ("job", "failed", at(100), at(105), "TIMED_OUT"),
        ("job", "going on", at(110), at(111), None),
        ("other", "of another target", at(0), at(1), "FAILED"),
    ]
    times = "start AS period_start_time", "end AS period_end_time", "state AS result_state"
    jobs = spark.createDataFrame(rows, timeline)
    updates = spark.createDataFrame([("pipe", "stopped", at(0), at(5), "CANCELED")], timeline)
    names = [
        ("job", "upi-sentinel-old-name-dev", at(-9)),
        ("job", "upi-sentinel-refresh-lakehouse-dev", at(0)),
        ("other", "upi-sentinel-refresh-lakehouse-test", at(0)),
        ("pipe", "upi-sentinel-lakehouse-dev", at(0)),
    ]
    names = spark.createDataFrame(names, "id STRING, name STRING, change_time TIMESTAMP")
    query = SQL["runs"]
    for table, frame in {
        "system.lakeflow.job_run_timeline": jobs.selectExpr("id job_id", "run run_id", *times),
        "system.lakeflow.pipeline_update_timeline": updates.selectExpr(
            "id pipeline_id", "run update_id", *times
        ),
        "system.lakeflow.jobs": names.where("id <> 'pipe'").withColumnRenamed("id", "job_id"),
        "system.lakeflow.pipelines": names.where("id = 'pipe'").withColumnRenamed(
            "id", "pipeline_id"
        ),
        "CROSS JOIN deployment": spark.sql("SELECT 'dev' AS target"),
    }.items():
        view = "local_" + table.split()[-1].split(".")[-1]
        frame.createOrReplaceTempView(view)
        query = query.replace(table, f"CROSS JOIN {view}" if "CROSS" in table else view)
    shown = {r.run_id: (r.name, r.result, r.minutes, r.failed) for r in spark.sql(query).collect()}
    assert shown == {
        "past an hour": ("refresh-lakehouse", "Succeeded", 70, 0),
        "tried twice": ("refresh-lakehouse", "Succeeded", 19, 0),
        "failed": ("refresh-lakehouse", "Failed", 5, 1),
        "going on": ("refresh-lakehouse", "Running", 1, 0),
        "stopped": ("lakehouse", "Cancelled", 5, 0),
    }

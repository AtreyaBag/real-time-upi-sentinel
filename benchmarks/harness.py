"""Run variants of one query in turn, check that they return the same, and keep what Spark did."""

import json
import statistics
import time
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

# The whole answer in one row: how many rows, and a fingerprint that changes if any value does
RESULT = "SELECT count(*) AS rows, bit_xor(xxhash64(*)) AS fingerprint FROM ({query})"


@dataclass(frozen=True)
class Variant:
    name: str
    query: str
    # Spark settings of this variant only
    settings: dict[str, object] = field(default_factory=dict)
    # Variants with the same group answer the same question, so their results must be equal
    group: str = ""


class DifferentResults(Exception):
    pass


def session(store: Path, memory: str = "8g", cores: int = 4) -> SparkSession:
    """Spark on this machine, with the tables that an earlier run left in ``store``."""
    spark = (
        SparkSession.builder.master(f"local[{cores}]")
        .appName("upi-benchmarks")
        .config("spark.driver.memory", memory)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", str(store))
        .config("spark.sql.session.timeZone", "UTC")
        # The default of 1 GB would leave three files, and nothing for a filter to skip
        .config("spark.databricks.delta.optimize.maxFileSize", 100 * 1024 * 1024)
        .config("spark.ui.showConsoleProgress", False)
        .config("spark.ui.retainedStages", 20000)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    for table in store.glob("*/_delta_log"):
        folder = table.parent
        spark.sql(f"CREATE TABLE IF NOT EXISTS {folder.name} USING delta LOCATION '{folder}'")
    return spark


def _get(spark: SparkSession, path: str):
    context = spark.sparkContext
    port = context.uiWebUrl.rsplit(":", 1)[1]
    url = f"http://localhost:{port}/api/v1/applications/{context.applicationId}/{path}"
    with urllib.request.urlopen(url, timeout=60) as answer:
        return json.load(answer)


def stages_of(spark: SparkSession, group: str) -> list[dict]:
    """What the Spark UI knows about each stage that ran for one query."""
    time.sleep(1)  # The UI hears of a finished stage a moment later
    jobs = [job for job in _get(spark, "jobs") if job.get("jobGroup") == group]
    wanted = {stage for job in jobs for stage in job["stageIds"]}
    found = []
    for stage in _get(spark, "stages?status=complete"):
        if stage["stageId"] not in wanted:
            continue
        path = f"stages/{stage['stageId']}/{stage['attemptId']}/taskSummary?quantiles=0.5,1.0"
        tasks = _get(spark, path)
        found.append(
            {
                "tasks": stage["numTasks"],
                "seconds": round(stage["executorRunTime"] / 1000, 1),
                "median_task": round(tasks["executorRunTime"][0] / 1000, 2),
                "longest_task": round(tasks["executorRunTime"][1] / 1000, 2),
                "input_mb": round(stage["inputBytes"] / 1e6, 1),
                "shuffle_read_mb": round(stage["shuffleReadBytes"] / 1e6, 1),
                "shuffle_write_mb": round(stage["shuffleWriteBytes"] / 1e6, 1),
                "largest_read_mb": round(tasks["shuffleReadMetrics"]["readBytes"][1] / 1e6, 1),
                "spill_mb": round(stage["diskBytesSpilled"] / 1e6, 1),
                "gc_seconds": round(stage["jvmGcTime"] / 1000, 1),
            }
        )
    return found


def _scans(plan) -> dict[str, int]:
    """Files and bytes that the plan's table scans really read."""
    totals = {"files": 0, "bytes": 0}

    def visit(node):
        name = node.getClass().getSimpleName()
        if name == "AdaptiveSparkPlanExec":
            return visit(node.executedPlan())
        if name.endswith("QueryStageExec"):
            return visit(node.plan())
        if name == "FileSourceScanExec":
            for key, metric in (("files", "numFiles"), ("bytes", "filesSize")):
                totals[key] += node.metrics().apply(metric).value()
        children = node.children()
        for i in range(children.size()):
            visit(children.apply(i))

    visit(plan)
    return totals


def remove_shuffles(spark: SparkSession, since: int) -> int:
    """Delete the shuffled data of finished queries. Otherwise it stays and fills the disk.

    Spark numbers its shuffles, so everything from ``since`` up to a new number has finished.
    """
    context = spark.sparkContext._jsc.sc()
    number = context.newShuffleId()
    for shuffle in range(since, number):
        context.cleaner().get().doCleanupShuffle(shuffle, True)
    return number + 1


def run_once(spark: SparkSession, variant: Variant, group: str) -> dict:
    before = {key: spark.conf.get(key, None) for key in variant.settings}
    for key, value in variant.settings.items():
        spark.conf.set(key, str(value))
    spark.sparkContext._jvm.System.gc()  # So that no run pays for the garbage of the one before
    spark.sparkContext.setJobGroup(group, variant.name)
    try:
        frame: DataFrame = spark.sql(RESULT.format(query=variant.query))
        start = time.perf_counter()
        row = frame.collect()[0]
        seconds = time.perf_counter() - start
    finally:
        for key, value in before.items():
            spark.conf.unset(key) if value is None else spark.conf.set(key, value)
    plan = frame._jdf.queryExecution().executedPlan()
    return {
        "seconds": round(seconds, 2),
        "rows": row.rows,
        "fingerprint": str(row.fingerprint),
        # What really ran. The plan that Spark started with follows it and is left out
        "plan": plan.toString().split("+- == Initial Plan ==")[0].rstrip().splitlines(),
        "read": _scans(plan),
        "stages": stages_of(spark, group),
    }


def compare(
    spark: SparkSession, name: str, variants: list[Variant], runs: int, say: Callable = print
) -> list[dict]:
    """Time every variant ``runs`` times, after one round that does not count.

    Each round starts with another variant, so that none always profits from what ran before it.
    """
    times = {variant.name: [] for variant in variants}
    last, answers, shuffle = {}, {}, 0
    for number in range(runs + 1):
        shift = number % len(variants)
        for variant in variants[shift:] + variants[:shift]:
            result = run_once(spark, variant, f"{name}/{variant.name}/{number}")
            shuffle = remove_shuffles(spark, shuffle)
            answer = (result["rows"], result["fingerprint"])
            if answers.setdefault(variant.group, answer) != answer:
                raise DifferentResults(f"{name}, {variant.name}: {answer}")
            say(f"{name} | {variant.name} | round {number} | {result['seconds']} s", flush=True)
            if number:
                times[variant.name].append(result["seconds"])
                last[variant.name] = result
    return [
        {
            "variant": variant.name,
            "group": variant.group,
            "settings": {key: str(value) for key, value in variant.settings.items()},
            "query": variant.query,
            "median": round(statistics.median(times[variant.name]), 2),
            "fastest": min(times[variant.name]),
            "slowest": max(times[variant.name]),
            "times": times[variant.name],
            **{k: v for k, v in last[variant.name].items() if k != "seconds"},
        }
        for variant in variants
    ]

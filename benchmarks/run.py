"""Make the data and run the experiments.

Usage: run.py prepare|all|EXPERIMENT [--rows N] [--runs N] [--memory 8g] [--only TEXT]
"""

import argparse
import json
import platform
import time
from pathlib import Path

import data
from experiments import EXPERIMENTS
from harness import compare, session


def timed(spark, store: Path, name: str, *statements: str) -> None:
    """Build one table and keep how long it took and what it looks like."""
    start = time.perf_counter()
    for statement in statements:
        spark.sql(statement)
    seconds = round(time.perf_counter() - start, 1)
    detail = spark.sql(f"DESCRIBE DETAIL {name}").first()
    entry = {"seconds": seconds, "files": detail.numFiles, "mb": round(detail.sizeInBytes / 1e6)}
    path = store / "tables.json"
    known = json.loads(path.read_text()) if path.exists() else {}
    path.write_text(json.dumps({**known, name: entry}, indent=1) + "\n")
    print(f"{name}: {entry}", flush=True)


def prepare(spark, store: Path, rows: int, small_file_rows: int) -> None:
    """Build every table that is not there yet."""
    for name in ("payments", "profiles", "merchants"):
        getattr(data, name)(spark, rows).createOrReplaceTempView(f"new_{name}")
    copy = "SELECT * FROM payments"
    statements = {
        "payments": ["CREATE TABLE payments USING delta AS SELECT * FROM new_payments"],
        "profiles": ["CREATE TABLE profiles USING delta AS SELECT * FROM new_profiles"],
        "merchants": ["CREATE TABLE merchants USING delta AS SELECT * FROM new_merchants"],
        "payments_small_files": [f"CREATE TABLE payments_small_files USING delta AS {copy}"],
        "payments_compacted": [
            "CREATE TABLE payments_compacted SHALLOW CLONE payments_small_files",
            "OPTIMIZE payments_compacted",
        ],
        "payments_by_day": [
            "CREATE TABLE payments_by_day USING delta PARTITIONED BY (day)"
            " AS SELECT *, date(event_ts) AS day FROM payments"
        ],
        "payments_clustered": [
            f"CREATE TABLE payments_clustered USING delta CLUSTER BY (payer_vpa) AS {copy}",
            "OPTIMIZE payments_clustered",
        ],
        "payments_clustered_both": [
            "CREATE TABLE payments_clustered_both USING delta CLUSTER BY (payer_vpa, event_ts)"
            f" AS {copy}",
            "OPTIMIZE payments_clustered_both",
        ],
    }
    for name, steps in statements.items():
        if spark.catalog.tableExists(name):
            continue
        if name == "payments_small_files":
            spark.conf.set("spark.sql.files.maxRecordsPerFile", small_file_rows)
        timed(spark, store, name, *steps)
        spark.conf.unset("spark.sql.files.maxRecordsPerFile")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("what", choices=["prepare", *EXPERIMENTS, "all"])
    parser.add_argument("--rows", type=int, default=100_000_000)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--memory", default="8g", help="for Spark, which has it for all cores")
    parser.add_argument("--only", help="run the variants with this text in their name")
    parser.add_argument("--small-file-rows", type=int, default=5_000)
    parser.add_argument("--results", type=Path, default=Path("results"))
    parser.add_argument("--data", type=Path, default=Path("/data"))
    args = parser.parse_args()
    args.results.mkdir(parents=True, exist_ok=True)
    results = args.results.resolve()
    spark = session(args.data, args.memory)
    if args.what in ("prepare", "all"):
        prepare(spark, results, args.rows, args.small_file_rows)
    for name in EXPERIMENTS if args.what == "all" else [args.what]:
        if name == "prepare":
            continue
        variants = [v for v in EXPERIMENTS[name](spark) if (args.only or "") in v.name]
        found = compare(spark, name, variants, args.runs)
        report = {
            "experiment": name,
            "payments": spark.table("payments").count(),
            "runs": args.runs,
            "spark": spark.version,
            "cores": spark.sparkContext.defaultParallelism,
            "memory": spark.conf.get("spark.driver.memory"),
            "machine": platform.machine(),
            "variants": found,
        }
        (results / f"{name}.json").write_text(json.dumps(report, indent=1) + "\n")
    spark.stop()


if __name__ == "__main__":
    main()

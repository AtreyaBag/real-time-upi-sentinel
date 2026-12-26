"""Make the data and run the experiments.

Usage: run.py prepare|all|<experiment> [--rows N] [--runs N]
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
    for name in ("payments", "profiles", "merchants"):
        getattr(data, name)(spark, rows).createOrReplaceTempView(f"new_{name}")
        timed(
            spark,
            store,
            name,
            f"CREATE OR REPLACE TABLE {name} USING delta AS SELECT * FROM new_{name}",
        )
    spark.conf.set("spark.sql.files.maxRecordsPerFile", small_file_rows)
    small = "CREATE OR REPLACE TABLE payments_small_files USING delta AS SELECT * FROM payments"
    timed(spark, store, "payments_small_files", small)
    spark.conf.unset("spark.sql.files.maxRecordsPerFile")
    timed(
        spark,
        store,
        "payments_compacted",
        "CREATE OR REPLACE TABLE payments_compacted SHALLOW CLONE payments_small_files",
        "OPTIMIZE payments_compacted",
    )
    timed(
        spark,
        store,
        "payments_by_day",
        "CREATE OR REPLACE TABLE payments_by_day USING delta PARTITIONED BY (day)"
        " AS SELECT *, date(event_ts) AS day FROM payments",
    )
    timed(
        spark,
        store,
        "payments_clustered",
        "CREATE OR REPLACE TABLE payments_clustered USING delta CLUSTER BY (payer_vpa)"
        " AS SELECT * FROM payments",
        "OPTIMIZE payments_clustered",
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("what", choices=["prepare", *EXPERIMENTS, "all"])
    parser.add_argument("--rows", type=int, default=100_000_000)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--small-file-rows", type=int, default=5_000)
    parser.add_argument("--results", type=Path, default=Path("results"))
    parser.add_argument("--data", type=Path, default=Path("/data"))
    args = parser.parse_args()
    args.results.mkdir(parents=True, exist_ok=True)
    results = args.results.resolve()
    spark = session(args.data)
    if args.what in ("prepare", "all"):
        prepare(spark, results, args.rows, args.small_file_rows)
    for name in EXPERIMENTS if args.what == "all" else [args.what]:
        if name == "prepare":
            continue
        found = compare(spark, name, EXPERIMENTS[name](spark), args.runs)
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

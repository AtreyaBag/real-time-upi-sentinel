import os
import time

import pytest
from pyspark.sql import SparkSession

os.environ["MLFLOW_DISABLE_TELEMETRY"] = "true"  # Tests never call home


@pytest.fixture(scope="session")
def spark():
    # Spark returns timestamps in the machine's zone, so fix it to get the same results anywhere
    os.environ["TZ"] = "UTC"
    time.tzset()
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", False)
        # The state store that Databricks uses, and the only one that supports transformWithState
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .getOrCreate()
    )
    yield session
    session.stop()

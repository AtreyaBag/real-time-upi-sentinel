import os
import time
import uuid

import psycopg
import pytest
from pyspark.sql import SparkSession

from postgres import Server

os.environ["MLFLOW_DISABLE_TELEMETRY"] = "true"  # No telemetry from tests


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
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
    # Every check stores its result here
    session.sql(f"CREATE SCHEMA ops LOCATION '{tmp_path_factory.mktemp('ops')}'")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def server():
    database = Server()
    yield database
    database.remove()


@pytest.fixture
def queue(server):
    """A new, empty review database, open as its owner. The app logs in as ``app``."""
    name = f"review_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(server.conninfo(), autocommit=True) as admin:
        if not admin.execute("SELECT 1 FROM pg_roles WHERE rolname = 'app'").fetchone():
            admin.execute("CREATE ROLE app LOGIN")
        admin.execute(f"CREATE DATABASE {name}")
    with psycopg.connect(server.conninfo(database=name), autocommit=True) as connection:
        yield connection

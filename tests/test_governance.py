"""Masks for personal data, and the checks that find a column nobody masked."""

import ast
import re
from pathlib import Path

import pytest

from upi_sentinel import governance, transforms
from upi_sentinel.config import Layout
from upi_sentinel.feeds import FEEDS
from upi_sentinel.governance import KINDS, Column

ROOT = Path(__file__).parents[1]
LAYOUT = Layout("spark_catalog")


def column(name, table="customers", type="STRING", kind=None, schema="silver"):
    return Column(schema, table, name, type, kind)


@pytest.mark.parametrize(
    ("kind", "value", "shown"),
    [
        ("address", "ravi.k@okbank", "ra***@okbank"),
        ("address", "ab@okbank", "***@okbank"),
        ("address", "a@okbank", "***@okbank"),
        ("address", "9876543210", "***"),  # Not an address, so nothing of it may show
        ("address", "@okbank", "***"),
        ("address", "ravi@", "***"),
        ("address", "", "***"),
        ("address", "ravi@home@okbank", "ra***@okbank"),
        ("number", "+91-0123456789", "******6789"),
        ("number", "1234567", "******"),
        ("number", "", "******"),
        ("name", "Ravi Kumar", "R***"),
        ("name", "", "***"),
        ("text", '{"vpa": "ravi@okbank"}', "***"),
        ("text", "", "***"),
    ],
)
def test_masks_hide_the_value(spark, kind, value, shown):
    data = spark.createDataFrame([(value,)], "v STRING")
    assert data.selectExpr(KINDS[kind][1]("v")).first()[0] == shown


@pytest.mark.parametrize("kind", KINDS)
def test_a_missing_value_stays_missing(spark, kind):
    sql_type, mask = KINDS[kind]
    data = spark.sql(f"SELECT CAST(NULL AS {sql_type}) AS v")
    assert data.selectExpr(mask("v")).first()[0] is None


def test_a_location_is_removed(spark):
    data = spark.createDataFrame([(18.52,)], "v DOUBLE")
    assert data.selectExpr(KINDS["location"][1]("v")).first()[0] is None


def test_every_kind_has_a_mask_and_a_policy():
    assert set(governance.COLUMNS.values()) == set(KINDS)
    statements = governance.mask_statements(LAYOUT)
    policies = [s for s in statements if "POLICY" in s]
    assert len(policies) == len(KINDS) == len(statements) - len(policies)
    # Everybody is masked unless they are a reader, so a new user starts without access
    assert all("TO `account users` EXCEPT `upi_pii_readers`" in p for p in policies)


def test_bronze_locations_are_text():
    assert column("lat", "payments", "STRING", schema="bronze").wanted == "text"
    assert column("lat", "payments", "DOUBLE").wanted == "location"


def test_names_of_shops_are_public_and_names_of_people_are_not():
    assert column("name", "merchants").wanted is None
    assert column("name", "customers").wanted == "name"


def test_only_missing_and_wrong_tags_are_set():
    columns = [
        column("vpa", kind="address"),
        column("phone", kind="address"),
        column("name"),
        column("home_city"),
    ]
    statements = governance.tag_statements(LAYOUT, columns)
    assert [re.search(r"`(\w+)` `upi_pii` = `(\w+)`", s).groups() for s in statements] == [
        ("phone", "number"),
        ("name", "name"),
    ]


def test_analysts_get_named_tables_and_never_a_schema():
    grants = governance.grant_statements(LAYOUT, [("silver", "customers"), ("ops", "x")])
    analysts = [g for g in grants if "upi_analysts" in g]
    assert sum("SELECT" in g for g in analysts) == 2
    assert not any("SELECT ON SCHEMA" in g or "bronze" in g or "VOLUME" in g for g in analysts)


def test_simulated_personal_data_is_all_covered(spark):
    """Bronze and silver columns of every feed are either masked or known to be harmless."""
    harmless = {"customer_id", "merchant_id", "txn_id", "event_ts", "updated_at", "onboarded_at"}
    harmless |= {"txn_type", "payee_type", "status", "category", "mcc", "kyc_level", "version"}
    harmless |= {"amount", "city", "home_city", "app_version", "_ingested_at", "_source_file"}
    for feed in FEEDS:
        fields = f"{feed.schema_hints}, _rescued_data STRING, _ingested_at TIMESTAMP"
        bronze = spark.createDataFrame([], f"{fields}, _source_file STRING")
        checked = transforms.check(bronze, feed)
        for schema, table, frame in (
            ("bronze", feed.name, bronze),
            ("silver", feed.name, transforms.valid(checked, feed)),
            ("silver", f"{feed.name}_quarantine", transforms.quarantined(checked, feed)),
        ):
            for field in frame.schema:
                kind = field.dataType.simpleString().upper()
                found = column(field.name, table, kind, schema=schema)
                known = field.name in harmless | {"failed_rules"}
                assert found.wanted or known or (table, field.name) in governance.PUBLIC, found


@pytest.mark.parametrize(
    ("value", "found"),
    [
        ("mail ravi.k@okbank now", 1),
        ("+91-0123456789", 1),
        ("+919876543210", 1),
        ("call 9876543210.", 1),
        ("SIM01234567890", 1),
        ("Pune", 0),
        ("Rs 48,900.50 at 18:45 on 20 Dec", 0),
        ("a9812345678b0c1d2e3f405162738495", 0),  # Digits inside a random id
        ("", 0),
        (None, 0),
    ],
)
def test_scan_finds_personal_data_in_free_text(spark, value, found):
    frame = spark.createDataFrame([(value, [value])], "remark STRING, remarks ARRAY<STRING>")
    frame.write.mode("overwrite").saveAsTable("spark_catalog.ops.scanned")
    columns = [column("remark"), column("remarks", type="ARRAY<STRING>")]
    query = governance.scan(LAYOUT, ("ops", "scanned"), columns)
    assert spark.sql(query).first()[0] == 2 * found


def test_a_long_number_in_an_id_is_fine_but_an_address_is_not(spark):
    frame = spark.createDataFrame([("123456789012345-july",), ("ravi@okbank",)], "txn_id STRING")
    frame.write.mode("overwrite").saveAsTable("spark_catalog.ops.scanned")
    query = governance.scan(LAYOUT, ("ops", "scanned"), [column("txn_id")])
    assert spark.sql(query).first()[0] == 1


def test_a_long_number_in_the_name_of_a_column_is_fine(spark):
    frame = spark.createDataFrame([("x",)], "field_1044340144794317 STRING")
    frame.write.mode("overwrite").saveAsTable("spark_catalog.ops.scanned")
    columns = [column("field_1044340144794317")]
    assert spark.sql(governance.scan(LAYOUT, ("ops", "scanned"), columns)).first()[0] == 0


def test_tables_that_the_pipeline_keeps_for_itself_stay_closed():
    assert governance.is_internal("__materialization_mat_1_alerts_1")
    assert governance.is_internal("event_log_dc0f8923_c3fd_49a3_90ef_0d3997ee8a55")
    assert not governance.is_internal("alerts")


class Catalog:
    """Runs plain queries on local Spark and records statements that only Databricks knows."""

    def __init__(self, spark, reader=True):
        self.spark, self.reader, self.statements = spark, reader, []

    def __getattr__(self, name):
        return getattr(self.spark, name)

    def sql(self, statement):
        words = "GRANT", "REVOKE", "SET TAG", "CREATE OR REPLACE FUNCTION", "CREATE OR REPLACE POL"
        if statement.startswith(words):
            self.statements.append(statement)
            return None
        if "is_account_group_member" in statement:
            return self.spark.sql(f"SELECT {str(self.reader).lower()}")
        return self.spark.sql(statement)


def protect(spark, monkeypatch, remark):
    """Protect a table with one known personal column and a new column nobody knows."""
    frame = spark.createDataFrame([("ravi@okbank", remark)], "vpa STRING, remark STRING")
    frame.write.mode("overwrite").saveAsTable("spark_catalog.ops.people")
    catalog = Catalog(spark)

    def read(_, layout):
        kind = "address" if any("SET TAG" in s for s in catalog.statements) else None
        names = {"vpa": kind, "remark": None}
        return [column(n, "people", kind=k, schema="ops") for n, k in names.items()], set()

    monkeypatch.setattr(governance, "read_columns", read)
    return catalog, lambda: governance.protect(catalog, LAYOUT)


def test_protect_tags_and_then_lets_analysts_read(spark, monkeypatch):
    catalog, run = protect(spark, monkeypatch, "fine")
    assert [c.name for c in run()] == ["vpa", "remark"]
    assert sum("SET TAG" in s for s in catalog.statements) == 1
    assert not any("REVOKE" in s for s in catalog.statements)


def test_analysts_lose_access_when_an_unknown_column_holds_personal_data(spark, monkeypatch):
    catalog, run = protect(spark, monkeypatch, "pay ravi@okbank")
    with pytest.raises(SystemExit, match="no personal data left in ops.people"):
        run()
    assert catalog.statements[-1].startswith("REVOKE USE CATALOG")


def test_nothing_runs_as_somebody_who_sees_masks(spark):
    governance.require_reader(Catalog(spark))
    with pytest.raises(PermissionError, match="upi_pii_readers"):
        governance.require_reader(Catalog(spark, reader=False))


def test_the_pipeline_checks_its_rights_before_it_reads_anything():
    body = ast.parse((ROOT / "pipelines" / "bronze.py").read_text()).body
    calls = [ast.unparse(node) for node in body if isinstance(node, (ast.Expr, ast.For))]
    assert calls[1] == "governance.require_reader(spark)"  # The first is the docstring

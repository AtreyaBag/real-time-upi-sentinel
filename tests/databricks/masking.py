"""What somebody without access to personal data can see and do, tried out as such a person.

Usage: masking.py CATALOG STAGE. The masking_test job runs ``prepare`` as somebody who sees
everything. Then it starts a job that runs ``verify`` as the account ``upi-sentinel-no-access``,
which is only a member of ``upi_analysts``.
"""

import sys

from pyspark.sql import SparkSession

from upi_sentinel import governance
from upi_sentinel.config import Layout

catalog, stage = sys.argv[1:]
layout = Layout(catalog)
spark = SparkSession.builder.getOrCreate()
FACTS = layout.table("ops", "masking_facts")
HIDDEN = {
    "address": r"^(..)?\*\*\*(@.+)?$",
    "number": r"^\*{6}.{0,4}$",
    "name": r"^.?\*\*\*$",
    "text": r"^\*\*\*$",
}
failures = []


def expect(name, actual, expected):
    print(f"{'PASS' if actual == expected else 'FAIL'}  {name}: {actual}", flush=True)
    if actual != expected:
        failures.append(name)


def first(query):
    return spark.sql(query).first()[0]


def tables(schemas):
    names = ", ".join(f"'{schema}'" for schema in schemas)
    rows = spark.sql(f"""
        SELECT table_schema, table_name FROM {catalog}.information_schema.tables
        WHERE table_schema IN ({names}) ORDER BY ALL""").collect()
    return [(row.table_schema, row.table_name) for row in rows]


def personal(table):
    """The personal columns of a table with their type. In ops, ``name`` is the name of a check."""
    if table[0] == "ops":
        return {}
    return {
        field.name: field.dataType.simpleString()
        for field in spark.table(layout.table(*table)).schema
        if field.name in governance.COLUMNS and (table[1], field.name) not in governance.PUBLIC
    }


def prepare():
    """Write down what is really in the tables, for comparison. Never a personal value in full."""
    governance.require_reader(spark)
    facts = []
    for table in tables(["bronze", "silver", "gold", "ops"]):
        name = ".".join(table)
        if name.startswith("ops.mask"):
            continue
        open_to_analysts = table[0] != "bronze" and not governance.is_internal(table[1])
        facts.append(
            (
                name,
                "rows" if open_to_analysts else "closed",
                None,
                first(f"SELECT count(*) FROM {catalog}.{table[0]}.`{table[1]}`"),
            )
        )
        if open_to_analysts:
            for column in personal(table):
                filled = f"SELECT count(`{column}`) FROM {layout.table(*table)}"
                facts.append((name, "filled", column, first(filled)))
    spark.createDataFrame(facts, "name STRING, fact STRING, column STRING, n BIGINT").write.mode(
        "overwrite"
    ).saveAsTable(FACTS)
    spark.sql(f"GRANT SELECT ON TABLE {FACTS} TO `{governance.ANALYSTS}`")
    # One known address, to search for. It belongs to a simulated customer.
    spark.sql(f"""
        CREATE OR REPLACE TABLE {FACTS}_example AS
        SELECT vpa AS example FROM {layout.table("silver", "customers")} LIMIT 1""")
    spark.sql(f"GRANT SELECT ON TABLE {FACTS}_example TO `{governance.ANALYSTS}`")


def verify():
    for group, expected in ((governance.READERS, False), (governance.ANALYSTS, True)):
        member = first(f"SELECT is_account_group_member('{group}')")
        expect(f"is a member of {group}", member, expected)
    facts = spark.table(FACTS).collect()
    rows = {f.name: f.n for f in facts if f.fact == "rows"}
    filled = {(f.name, f.column): f.n for f in facts if f.fact == "filled"}

    visible = {".".join(t) for t in tables(["bronze", "silver", "gold"])}
    expect("tables visible without access", visible - set(rows), set())
    for name, n in rows.items():
        table = tuple(name.split("."))
        expect(f"rows in {name}", first(f"SELECT count(*) FROM {catalog}.{name}"), n)
        for column, kind in personal(table).items():
            what = f"{name}.{column}"
            if kind == "double":
                hidden = f"count_if(`{column}` IS NOT NULL)"
                expect(f"real values in {what}", first(f"SELECT {hidden} FROM {catalog}.{name}"), 0)
                continue
            pattern = HIDDEN[governance.COLUMNS[column]]
            shown, real = spark.sql(f"""
                SELECT count(`{column}`), count_if(`{column}` NOT RLIKE r'{pattern}')
                FROM {catalog}.{name}""").first()
            expect(f"real values in {what}", real, 0)
            expect(f"masked values in {what}", shown, filled[name, column])

    # Ways around a mask
    example = f"(SELECT example FROM {FACTS}_example)"
    customers = layout.table("silver", "customers")
    expect("the example is a real address", first(f"SELECT {example} RLIKE '^[^*]+@'"), True)
    found = first(f"SELECT count(*) FROM {customers} WHERE vpa = {example}")
    expect("customers found by their real address", found, 0)

    refused = {
        f"read {name}": f"SELECT * FROM {catalog}.{name.replace('.', '.`')}` LIMIT 1"
        for name in (f.name for f in facts if f.fact == "closed")
    }
    refused |= {
        "read the raw files": f"SELECT * FROM text.`{layout.landing_path}/customers/` LIMIT 1",
        "list the raw files": f"LIST '{layout.landing_path}'",
        "remove a mask": f"DROP POLICY upi_mask_address ON CATALOG {catalog}",
        "remove a tag": f"UNSET TAG ON COLUMN {customers}.vpa {governance.TAG}",
        "change a mask": f"CREATE OR REPLACE FUNCTION {layout.table('ops', 'mask_address')}"
        "(value STRING) RETURNS STRING RETURN value",
        "read all of silver": f"GRANT SELECT ON SCHEMA {catalog}.silver TO `{governance.ANALYSTS}`",
        "change data": f"DELETE FROM {layout.table('silver', 'decisions')} WHERE true",
    }
    for action, statement in refused.items():
        try:
            spark.sql(statement).collect()
            outcome = "allowed"
        except Exception as error:
            text = str(error)
            denied = any(
                word in text
                for word in ("PERMISSION", "INSUFFICIENT", "NOT_FOUND", "UNAUTHORIZED", "denied")
            )
            outcome = "refused" if denied else text[:300]
            print(f"INFO  {action}: {text[:100]}")
        expect(f"may {action}", outcome, "refused")
    # Older versions would show the values without a mask, if they could be read
    try:
        old = f"SELECT count_if(vpa NOT RLIKE r'{HIDDEN['address']}') FROM {customers}"
        expect("real values in an older version", first(f"{old} VERSION AS OF 1"), 0)
    except Exception as error:
        print(f"PASS  an older version cannot be read: {str(error)[:150]}")


{"prepare": prepare, "verify": verify}[stage]()
if failures:
    raise SystemExit(f"{len(failures)} checks failed: {', '.join(failures)}")

"""Hide personal data from everyone who does not need it, and prove that none was missed.

Every column with personal data gets a tag that says what it holds. One policy for each kind of data
masks all columns with that tag in the whole catalog, also in tables made later. Only the group
``upi_pii_readers`` sees the real values. The pipeline must run as a member of that group, because
otherwise it would read masked values and store them for good.
"""

import argparse
from dataclasses import dataclass

from pyspark.sql import SparkSession

from . import checks, monitoring
from .config import Layout

TAG = "upi_pii"
READERS = "upi_pii_readers"  # See real values
ANALYSTS = "upi_analysts"  # May query silver, gold and ops, with personal data masked
SCHEMAS = ["bronze", "silver", "gold"]


def address(value: str) -> str:
    """The SQL that hides most of an address: ``ravi.k@okbank`` becomes ``ra***@okbank``.

    A name of one or two letters is hidden completely, and so is text that is not an address.
    """
    name = f"substring_index({value}, '@', 1)"
    shown = f"IF(length({name}) > 2, left({name}, 2), '')"
    hidden = f"concat({shown}, '***@', substring_index({value}, '@', -1))"
    return f"IF({value} IS NULL, NULL, IF({value} LIKE '%_@_%', {hidden}, '***'))"


def last_digits(value: str) -> str:
    """The SQL that keeps the last 4 characters of a number that has at least 8."""
    shown = f"IF(length({value}) >= 8, right({value}, 4), '')"
    return f"IF({value} IS NULL, NULL, concat('******', {shown}))"


# What a column holds, the SQL type, and what someone without access sees instead
KINDS = {
    "address": ("STRING", address),
    "number": ("STRING", last_digits),
    "name": ("STRING", lambda value: f"concat(left({value}, 1), '***')"),
    "text": ("STRING", lambda value: f"IF({value} IS NULL, NULL, '***')"),
    "location": ("DOUBLE", lambda value: "CAST(NULL AS DOUBLE)"),
}

COLUMNS = {
    "vpa": "address",
    "payer_vpa": "address",
    "payee_vpa": "address",
    "decided_by": "address",
    "phone": "number",
    "account_number": "number",
    "name": "name",
    "device_id": "text",
    "note": "text",
    # A rejected row as it was received, with everything in it
    "received": "text",
    "_corrupt_record": "text",
    "_rescued_data": "text",
    "lat": "location",
    "lon": "location",
}
PUBLIC = {("merchants", "name")}  # A shop's name is on its door

ADDRESS_PATTERN = "[A-Za-z0-9._-]{2,}@[A-Za-z]{2,}"
# A phone or account number. The simulator's accounts start with SIM.
NUMBER_PATTERN = r"(^|[^0-9A-Za-z])(\+?91[- ]?|SIM)?[0-9]{9,18}([^0-9A-Za-z]|$)"


@dataclass(frozen=True)
class Column:
    schema: str
    table: str
    name: str
    type: str
    kind: str | None = None  # The tag it has now

    @property
    def wanted(self) -> str | None:
        """The tag it should have. Bronze holds locations as text."""
        if (self.table, self.name) in PUBLIC:
            return None
        kind = COLUMNS.get(self.name)
        return "text" if kind == "location" and self.type == "STRING" else kind


def is_internal(table: str) -> bool:
    """Tables that the pipeline keeps for itself. Nobody is granted access to them.

    Its event log holds the email address of whoever started an update.
    """
    return table.startswith(("__", "event_log_"))


def mask_statements(layout: Layout) -> list[str]:
    """One function and one policy for each kind of data. Safe to repeat."""
    statements = []
    for kind, (sql_type, mask) in KINDS.items():
        function = layout.table("ops", f"mask_{kind}")
        statements += [
            f"CREATE OR REPLACE FUNCTION {function}(value {sql_type}) RETURNS {sql_type} "
            f"RETURN {mask('value')}",
            f"CREATE OR REPLACE POLICY upi_mask_{kind} ON CATALOG {layout.catalog} "
            f"COLUMN MASK {function} TO `account users` EXCEPT `{READERS}` "
            f"FOR TABLES MATCH COLUMNS has_tag_value('{TAG}', '{kind}') AS hidden "
            "ON COLUMN hidden",
        ]
    return statements


def tag_statements(layout: Layout, columns: list[Column]) -> list[str]:
    """Only for columns whose tag is missing or wrong."""
    return [
        f"SET TAG ON COLUMN {layout.table(c.schema, c.table)}.`{c.name}` `{TAG}` = `{c.wanted}`"
        for c in columns
        if c.wanted and c.kind != c.wanted
    ]


def grant_statements(layout: Layout, tables: list[tuple[str, str]]) -> list[str]:
    """Let analysts read each table by name. A grant on a schema would include internal tables.

    Readers of real values may read the whole catalog.
    """
    schemas = sorted({schema for schema, _ in tables})
    return [
        f"GRANT USE CATALOG ON CATALOG {layout.catalog} TO `{ANALYSTS}`",
        *[f"GRANT USE SCHEMA ON SCHEMA {layout.catalog}.{s} TO `{ANALYSTS}`" for s in schemas],
        *[f"GRANT SELECT ON TABLE {layout.table(*table)} TO `{ANALYSTS}`" for table in tables],
        f"GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG {layout.catalog} TO `{READERS}`",
    ]


def scan(layout: Layout, table: tuple[str, str], columns: list[Column]) -> str:
    """Count values that look personal in columns that nobody tagged.

    An id or a file name may well be a long number, so there only addresses count.
    """
    found = []
    for c in columns:
        is_id = c.name.endswith(("_id", "_source_file"))
        for pattern in [ADDRESS_PATTERN] if is_id else [ADDRESS_PATTERN, NUMBER_PATTERN]:
            # An array, because the text of a struct would include the name of the column
            found.append(f"count_if(to_json(array(`{c.name}`)) RLIKE r'{pattern}')")
    return f"SELECT {' + '.join(found)} FROM {layout.table(*table)}"


def read_columns(spark: SparkSession, layout: Layout) -> tuple[list[Column], set]:
    """Every column of the data tables with its tag, and which of the tables are views."""
    schemas = ", ".join(f"'{schema}'" for schema in SCHEMAS)
    information = f"{layout.catalog}.information_schema"
    rows = spark.sql(f"""
        SELECT c.table_schema, c.table_name, c.column_name, c.full_data_type, t.tag_value,
               x.table_type = 'VIEW' AS is_view
        FROM {information}.columns c
        JOIN {information}.tables x USING (table_schema, table_name)
        LEFT JOIN {information}.column_tags t
          ON t.schema_name = c.table_schema AND t.table_name = c.table_name
         AND t.column_name = c.column_name AND t.tag_name = '{TAG}'
        WHERE c.table_schema IN ({schemas})
        ORDER BY 1, 2, c.ordinal_position""").collect()
    columns = [
        Column(r.table_schema, r.table_name, r.column_name, r.full_data_type.upper(), r.tag_value)
        for r in rows
        if not is_internal(r.table_name)
    ]
    return columns, {(r.table_schema, r.table_name) for r in rows if r.is_view}


def protection_checks(layout: Layout, columns: list[Column], views: set) -> dict[str, str]:
    """Queries that return the number of problems, as in ``checks.py``."""
    untagged = [c for c in columns if c.kind != c.wanted and (c.schema, c.table) not in views]
    for c in untagged:
        print(f"INFO  {c.schema}.{c.table}.{c.name} is tagged {c.kind}, not {c.wanted}")
    queries = {"every personal column is tagged": f"SELECT {len(untagged)}"}
    for table in dict.fromkeys((c.schema, c.table) for c in columns):
        rest = [
            c
            for c in columns
            if (c.schema, c.table) == table
            and c.wanted is None
            and ("STRING" in c.type or "VARIANT" in c.type)
        ]
        if rest:
            queries[f"no personal data left in {'.'.join(table)}"] = scan(layout, table, rest)
    return queries


def require_reader(spark: SparkSession) -> None:
    """Stop unless the current user sees real values, so that a mask is never stored as data."""
    if not spark.sql(f"SELECT is_account_group_member('{READERS}')").first()[0]:
        raise PermissionError(f"This must run as a member of the group {READERS}")


def protect(spark: SparkSession, layout: Layout) -> list[Column]:
    """Mask all personal data, and prove it. Returns the columns that analysts may read."""
    for statement in mask_statements(layout):
        spark.sql(statement)
    columns, views = read_columns(spark, layout)
    new = tag_statements(layout, [c for c in columns if (c.schema, c.table) not in views])
    for statement in new:
        spark.sql(statement)
    print(f"INFO  {len(new)} columns tagged")

    columns, views = read_columns(spark, layout)
    if failed := checks.run(spark, layout, "protection", protection_checks(layout, columns, views)):
        # Without this right, no other right in the catalog has any effect
        spark.sql(f"REVOKE USE CATALOG ON CATALOG {layout.catalog} FROM `{ANALYSTS}`")
        raise SystemExit(f"Analysts lost their access: {', '.join(failed)}")
    return [c for c in columns if c.schema != "bronze"]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="govern", description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--target", required=True, help="to find this target's jobs")
    args = parser.parse_args(argv)
    layout = Layout(args.catalog)
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    require_reader(spark)
    readable = dict.fromkeys((c.schema, c.table) for c in protect(spark, layout))
    monitoring.create(spark, layout, args.target)
    readable |= dict.fromkeys(("ops", name) for name in [*monitoring.VIEWS, checks.RESULTS])
    for statement in grant_statements(layout, list(readable)):
        spark.sql(statement)
    print(f"INFO  {ANALYSTS} may read {len(readable)} tables and views")
    if failed := checks.run(spark, layout, "monitoring", monitoring.checks(layout)):
        raise SystemExit(f"{len(failed)} checks failed: {', '.join(failed)}")

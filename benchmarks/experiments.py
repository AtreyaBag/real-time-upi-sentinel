"""The tuning experiments. Within one, only one thing changes between the variants."""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from harness import Variant

AQE = "spark.sql.adaptive.enabled"
SKEW_JOIN = "spark.sql.adaptive.skewJoin.enabled"
PARTITIONS = "spark.sql.shuffle.partitions"
COALESCE = "spark.sql.adaptive.coalescePartitions.enabled"
HOT = "m00000000@okaxis"
SALTS = 16


# 1. Skew: one merchant gets a large share of all payments


def _hot_payments(share: int) -> str:
    """All payments, with the given percentage of them paid to one merchant."""
    return f"""SELECT txn_id, event_ts, amount,
        if(pmod(xxhash64(txn_id, 'hot'), 100) < {share}, '{HOT}', payee_vpa) AS payee
        FROM payments"""


# The project's own lookup: the payee's profile as it was when the payment was made
AS_OF = "p.event_ts >= v.valid_from AND (v.valid_to IS NULL OR p.event_ts < v.valid_to)"


def _join(share: int) -> str:
    return f"""SELECT p.txn_id, p.amount, v.version, v.name, v.kyc_level
        FROM ({_hot_payments(share)}) p JOIN profiles v ON p.payee = v.vpa AND {AS_OF}"""


def _salted_join(share: int, only_hot: bool) -> str:
    hot_left, hot_right = (f"payee = '{HOT}'", f"vpa = '{HOT}'") if only_hot else ("true", "true")
    return f"""SELECT p.txn_id, p.amount, v.version, v.name, v.kyc_level
        FROM (SELECT *, if({hot_left}, int(pmod(xxhash64(txn_id), {SALTS})), 0) AS salt
              FROM ({_hot_payments(share)})) p
        JOIN (SELECT *, explode(if({hot_right}, sequence(0, {SALTS - 1}), array(0))) AS salt
              FROM profiles) v
        ON p.payee = v.vpa AND p.salt = v.salt AND {AS_OF}"""


def skew(spark: SparkSession) -> list[Variant]:
    variants = []
    for share in (10, 50):
        group, off = f"{share}% to one merchant", {SKEW_JOIN: False}
        variants += [
            Variant(f"{share}%: no fix", _join(share), off, group),
            Variant(f"{share}%: Spark splits it", _join(share), {SKEW_JOIN: True}, group),
            Variant(f"{share}%: salt the hot key", _salted_join(share, True), off, group),
        ]
    everything = _salted_join(50, False)
    return [*variants, Variant("50%: salt every key", everything, off, group)]


# 2. Joins: a small table and a large one, sent to every core or sorted


def joins(spark: SparkSession) -> list[Variant]:
    small = """SELECT /*+ {hint} */ p.txn_id, p.amount, m.category
        FROM payments p LEFT JOIN merchants m ON p.payee_vpa = m.vpa"""
    large = f"""SELECT /*+ {{hint}} */ p.txn_id, p.amount, m.version, m.name
        FROM payments p JOIN profiles m ON p.payee_vpa = m.vpa
        AND {AS_OF.replace("v.", "m.")}"""
    return [
        Variant(f"{size}: {name}", query.format(hint=hint), {}, size)
        for size, query in (("small table", small), ("large table", large))
        for name, hint in (("sort-merge", "MERGE(m)"), ("broadcast", "BROADCAST(m)"))
    ] + [
        Variant("small table: Spark decides", small.replace("/*+ {hint} */", ""), {}, "small table")
    ]


# 3. Shuffle partitions: the time since a customer's previous payment needs a full sort


def _since_last(where: str) -> str:
    return f"""SELECT txn_id, unix_timestamp(event_ts) - unix_timestamp(lag(event_ts) OVER (
        PARTITION BY payer_vpa ORDER BY event_ts, txn_id)) AS since_last FROM payments {where}"""


def _partitions(query: str, numbers: tuple[int, ...]) -> list[Variant]:
    fixed = [
        Variant(f"{number} partitions", query, {PARTITIONS: number, COALESCE: False})
        for number in numbers
    ]
    return [*fixed, Variant("Spark merges 2000", query, {PARTITIONS: 2000, COALESCE: True})]


def partitions(spark: SparkSession) -> list[Variant]:
    return _partitions(_since_last(""), (4, 32, 200, 2000))


def partitions_small(spark: SparkSession) -> list[Variant]:
    """The same settings for about the first hundredth of the payments."""
    return _partitions(_since_last("WHERE event_ts < '2026-11-22 07:12:00'"), (4, 200, 2000))


# 4. Small files: the same rows in many files, as a stream leaves them, and after OPTIMIZE


def files(spark: SparkSession) -> list[Variant]:
    query = """SELECT city, date(event_ts) AS day, count(*) AS payments, sum(amount) AS amount
        FROM {table} GROUP BY ALL"""
    return [
        Variant("small files", query.format(table="payments_small_files")),
        Variant("after OPTIMIZE", query.format(table="payments_compacted")),
    ]


# 5. Layout: which files a filter can skip


def layout(spark: SparkSession) -> list[Variant]:
    questions = {
        "one day": "SELECT * FROM {table}"
        " WHERE event_ts >= '2026-12-05' AND event_ts < '2026-12-06'",
        "one customer": "SELECT * FROM {table} WHERE payer_vpa = 'c00000042@paytm'",
        "everything": "SELECT city, count(*), sum(amount) FROM {table} GROUP BY city",
    }
    # The partitioned table can only skip by its own column
    by_day = "WHERE day = '2026-12-05' AND"
    columns = "txn_id, event_ts, payer_vpa, payee_vpa, amount, city, device_id"
    variants = []
    for question, query in questions.items():
        for name, table in (
            ("as loaded", "payments"),
            ("partitioned by day", "payments_by_day"),
            ("clustered by customer", "payments_clustered"),
            ("clustered by both", "payments_clustered_both"),
        ):
            text = query.replace("SELECT *", f"SELECT {columns}").format(table=table)
            if table == "payments_by_day" and question == "one day":
                text = text.replace("WHERE", by_day)
            variants.append(Variant(f"{question}: {name}", text, {}, question))
    return variants


# 6. Functions: hide the name in a UPI address, as the project's mask does


def mask(value: str | None) -> str | None:
    if value is None:
        return None
    name, at, bank = value.partition("@")
    if not (name and bank):
        return "***"
    return f"{name[:2] if len(name) > 2 else ''}***@{bank.rpartition('@')[2]}"


BUILT_IN = """if({0} IS NULL, NULL, if({0} LIKE '%_@_%', concat(
    if(length(substring_index({0}, '@', 1)) > 2, left(substring_index({0}, '@', 1), 2), ''),
    '***@', substring_index({0}, '@', -1)), '***'))"""


def functions(spark: SparkSession) -> list[Variant]:
    def pandas_mask(values):
        return values.map(mask)

    def arrow_mask(values):
        import pyarrow.compute as pc

        name = pc.list_element(pc.split_pattern(values, "@"), 0)
        shown = pc.if_else(
            pc.greater(pc.utf8_length(name), 2), pc.utf8_slice_codeunits(name, 0, 2), ""
        )
        bank = pc.replace_substring_regex(values, "^.*@", "")
        hidden = pc.binary_join_element_wise(shown, bank, "***@")
        return pc.if_else(pc.match_substring_regex(values, "^.+@.+"), hidden, "***")

    import pandas as pd
    import pyarrow as pa

    pandas_mask.__annotations__ = {"values": pd.Series, "return": pd.Series}
    arrow_mask.__annotations__ = {"values": pa.Array, "return": pa.Array}
    spark.udf.register("mask_rows", F.udf(mask, StringType(), useArrow=False))
    spark.udf.register("mask_arrow_rows", F.udf(mask, StringType(), useArrow=True))
    spark.udf.register("mask_pandas", F.pandas_udf(pandas_mask, StringType()))
    spark.udf.register("mask_arrow", F.arrow_udf(arrow_mask, StringType()))
    calls = {
        "Python, row by row": "mask_rows({0})",
        "Python, sent with Arrow": "mask_arrow_rows({0})",
        "pandas": "mask_pandas({0})",
        "Arrow functions": "mask_arrow({0})",
        "built-in SQL": BUILT_IN,
    }
    return [
        Variant(name, f"SELECT txn_id, {call.format('payer_vpa')} AS hidden FROM payments")
        for name, call in calls.items()
    ]


EXPERIMENTS = {
    "skew": skew,
    "joins": joins,
    "partitions": partitions,
    "partitions_small": partitions_small,
    "files": files,
    "layout": layout,
    "functions": functions,
}

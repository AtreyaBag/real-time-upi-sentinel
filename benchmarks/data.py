"""The benchmark data: 30 days of payments in the shape of the project's silver tables.

Every value is calculated from the row number, so any machine makes the same rows. Payments arrive
in the order of time, as they do in the real pipeline.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

START = "timestamp'2026-11-22 00:00:00'"
DAYS = 30


def sizes(rows: int) -> dict[str, int]:
    return {"customers": max(rows // 20, 100), "merchants": max(rows // 200, 10)}


def _part(key: str) -> str:
    """A number from 0 to 1 that looks random but depends only on the row."""
    return f"(pmod(xxhash64(id, '{key}'), 1000003) / 1000003D)"


def _vpa(letter: str, number: str) -> str:
    bank = f"element_at(array('okaxis', 'ybl', 'paytm', 'okhdfc', 'upi'), int({number} % 5) + 1)"
    return f"concat('{letter}', lpad({number}, 8, '0'), '@', {bank})"


def payments(spark: SparkSession, rows: int) -> DataFrame:
    count = sizes(rows)
    # Files of about 100 MB for 100 million rows, each with the payments of about a day
    numbered = spark.range(0, rows, 1, max(rows // 3_000_000, 4)).selectExpr(
        "id",
        # Some customers and shops are much busier than others
        f"bigint({count['customers']} * pow({_part('payer')}, 2)) AS payer",
        f"{_part('kind')} < 0.6 AS to_merchant",
        f"bigint({count['merchants']} * pow({_part('shop')}, 3)) AS shop",
        f"bigint({count['customers']} * {_part('person')}) AS person",
    )
    return numbered.selectExpr(
        "concat('T', lpad(id, 11, '0')) AS txn_id",
        f"timestampadd(SECOND, bigint(id * {DAYS * 86400}D / {rows}), {START}) AS event_ts",
        f"{_vpa('c', 'payer')} AS payer_vpa",
        f"if(to_merchant, {_vpa('m', 'shop')}, {_vpa('c', 'person')}) AS payee_vpa",
        f"cast(1 + 4999 * pow({_part('amount')}, 4) AS decimal(12, 2)) AS amount",
        "concat('city_', lpad(pmod(xxhash64(payer), 50), 2, '0')) AS city",
        "substr(sha2(string(payer), 256), 1, 16) AS device_id",
    )


def profiles(spark: SparkSession, rows: int) -> DataFrame:
    """The history (SCD2) of everybody who can be paid, with one to three versions each."""
    count = sizes(rows)
    people = spark.range(count["customers"]).selectExpr("id", "'c' AS letter")
    shops = spark.range(count["merchants"]).selectExpr("id", "'m' AS letter")
    versions = (
        people.union(shops)
        .withColumn("last", F.expr("int(pmod(xxhash64(letter, id), 3))"))
        .withColumn("version", F.expr("explode(sequence(0, last))"))
    )
    return versions.selectExpr(
        f"if(letter = 'c', {_vpa('c', 'id')}, {_vpa('m', 'id')}) AS vpa",
        "version",
        "concat('Name ', sha2(concat(letter, id), 256)) AS name",
        "element_at(array('MIN', 'FULL', 'NONE'), version + 1) AS kyc_level",
        f"if(version = 0, timestamp'2020-01-01', {START} + make_dt_interval(10 * version))"
        " AS valid_from",
        f"if(version = last, NULL, {START} + make_dt_interval(10 * (version + 1))) AS valid_to",
    )


def merchants(spark: SparkSession, rows: int) -> DataFrame:
    """A small table to look things up in."""
    return spark.range(sizes(rows)["merchants"]).selectExpr(
        f"{_vpa('m', 'id')} AS vpa",
        "element_at(array('food', 'fuel', 'bills', 'travel', 'health'),"
        " int(pmod(xxhash64(id), 5)) + 1) AS category",
    )

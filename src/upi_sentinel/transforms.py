"""Bronze to silver logic as plain DataFrame functions, so it can be tested without Databricks."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .feeds import Feed

ARRIVAL = ["_ingested_at", "_source_file"]
DUPLICATE_WINDOW = "7 days"


def check(bronze: DataFrame, feed: Feed) -> DataFrame:
    """Type every field and list the rules each row fails. Drops nothing."""
    received = [c for c in bronze.columns if c not in ARRIVAL]
    typed = bronze.select(
        *[F.expr(to_type(field)).alias(field) for field, to_type in feed.fields.items()],
        "_corrupt_record",
        *ARRIVAL,
        F.to_json(F.struct(*received)).alias("received"),
    )
    failed = [
        F.when(~F.coalesce(F.expr(rule), F.lit(False)), F.lit(name))
        for name, rule in feed.rules.items()
    ]
    return typed.withColumn("failed_rules", F.array_compact(F.array(*failed)))


def valid(checked: DataFrame, feed: Feed) -> DataFrame:
    return checked.where(F.size("failed_rules") == 0).select(*feed.fields, *ARRIVAL)


def quarantined(checked: DataFrame, feed: Feed) -> DataFrame:
    """Failed rows with the reasons, and everything that was received."""
    return checked.where(F.size("failed_rules") > 0).select(
        feed.key, "failed_rules", "received", *ARRIVAL
    )


def drop_repeats(payments: DataFrame) -> DataFrame:
    """Keep the first arrival of each payment.

    The watermark follows arrival time, not event time. An event-time watermark would silently
    drop late payments, and whole older periods when history is loaded after newer data.
    """
    return payments.withWatermark("_ingested_at", DUPLICATE_WINDOW).dropDuplicatesWithinWatermark(
        ["txn_id"]
    )


def _as_of(profiles: DataFrame, vpa: str, columns: dict[str, str]) -> tuple[DataFrame, F.Column]:
    """Profile columns under new names, and the condition for the version valid at event time."""
    side = profiles.select(
        F.col("vpa").alias("_vpa"),
        F.col("__START_AT").alias("_from"),
        F.col("__END_AT").alias("_to"),
        *[F.col(old).alias(new) for old, new in columns.items()],
    )
    condition = (
        (F.col(vpa) == side["_vpa"])
        & (F.col("event_ts") >= side["_from"])
        & (side["_to"].isNull() | (F.col("event_ts") < side["_to"]))
    )
    return side, condition


def enrich(payments: DataFrame, customers: DataFrame, merchants: DataFrame) -> DataFrame:
    """Add who paid whom, as each profile stood when the payment was made.

    Unknown parties stay in, with NULL profile columns. No phone or account number is copied.
    """
    lookups = [
        (
            customers,
            "payer_vpa",
            {
                "customer_id": "payer_customer_id",
                "home_city": "payer_home_city",
                "kyc_level": "payer_kyc_level",
            },
        ),
        (customers, "payee_vpa", {"customer_id": "payee_customer_id"}),
        (
            merchants,
            "payee_vpa",
            {
                "merchant_id": "payee_merchant_id",
                "category": "payee_category",
                "mcc": "payee_mcc",
                "city": "payee_city",
                "onboarded_at": "payee_onboarded_at",
            },
        ),
    ]
    for profiles, vpa, columns in lookups:
        side, condition = _as_of(profiles, vpa, columns)
        payments = payments.join(side, condition, "left").drop("_vpa", "_from", "_to")
    return payments

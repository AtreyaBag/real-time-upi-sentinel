"""Gold totals as plain DataFrame functions. Days are Indian calendar days."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

DAY = "date(from_utc_timestamp(event_ts, 'Asia/Kolkata'))"
PAID = "status = 'SUCCESS'"


def _with_alerts(payments: DataFrame, alerts: DataFrame) -> DataFrame:
    severities = alerts.select("txn_id", F.col("severity").alias("alert"))
    return payments.join(severities, "txn_id", "left")


def _measures() -> list:
    """Counted the same way in every table, so the tables can be compared."""
    return [
        F.count("*").alias("payments"),
        F.sum("amount").alias("amount"),
        F.count_if(F.expr(PAID)).alias("successful_payments"),
        F.expr(f"coalesce(sum(amount) FILTER (WHERE {PAID}), 0)").alias("successful_amount"),
        F.count("alert").alias("alerts"),
        F.count_if(F.expr("alert = 'HIGH'")).alias("high_alerts"),
        F.expr("coalesce(sum(amount) FILTER (WHERE alert IS NOT NULL), 0)").alias("alert_amount"),
    ]


def daily_totals(payments: DataFrame, alerts: DataFrame) -> DataFrame:
    return (
        _with_alerts(payments, alerts)
        .groupBy(F.expr(DAY).alias("day"), "payee_type")
        .agg(*_measures())
    )


def daily_reasons(alerts: DataFrame) -> DataFrame:
    """Alerts for each reason. An alert has several reasons, so do not add these up."""
    return (
        alerts.select(F.expr(DAY).alias("day"), F.explode("reason_codes").alias("reason"), "amount")
        .groupBy("day", "reason")
        .agg(F.count("*").alias("alerts"), F.sum("amount").alias("alert_amount"))
    )


def merchant_risk(enriched: DataFrame, alerts: DataFrame) -> DataFrame:
    return (
        _with_alerts(enriched.where("payee_merchant_id IS NOT NULL"), alerts)
        .groupBy(F.col("payee_merchant_id").alias("merchant_id"))
        .agg(
            F.max("payee_category").alias("category"),
            F.max("payee_onboarded_at").alias("onboarded_at"),
            *_measures(),
            F.countDistinct("payer_vpa").alias("payers"),
            F.count_if(F.expr("txn_type = 'COLLECT'")).alias("collect_requests"),
            F.max("event_ts").alias("last_payment_at"),
        )
    )


def customer_360(enriched: DataFrame, alerts: DataFrame) -> DataFrame:
    """One row for each customer who sent or received money, with both sides next to each other."""
    payments = _with_alerts(enriched, alerts)
    sent = (
        payments.where("payer_customer_id IS NOT NULL")
        .groupBy(F.col("payer_customer_id").alias("customer_id"))
        .agg(
            *_measures(),
            F.countDistinct("device_id").alias("devices"),
            F.countDistinct("payee_vpa").alias("payees"),
            F.max("event_ts").alias("last_sent_at"),
        )
    )
    received = (
        payments.where("payee_customer_id IS NOT NULL")
        .groupBy(F.col("payee_customer_id").alias("customer_id"))
        .agg(
            F.count("*").alias("received_payments"),
            F.expr(f"coalesce(sum(amount) FILTER (WHERE {PAID}), 0)").alias("received_amount"),
            F.count("alert").alias("received_alerts"),
            F.countDistinct("payer_vpa").alias("payers"),
            F.max("event_ts").alias("last_received_at"),
        )
    )
    # A customer may be on one side only. Their counts are then 0, not unknown
    both = sent.join(received, "customer_id", "full")
    zero = [c for c, kind in both.dtypes if kind == "bigint" or kind.startswith("decimal")]
    return both.withColumns(
        {c: F.coalesce(F.col(c), F.lit(0)).cast(both.schema[c].dataType) for c in zero}
    )

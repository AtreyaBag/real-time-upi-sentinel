"""Features from each account's recent payments, then scores, alerts and gold totals."""

import mlflow
from pyspark import pipelines as dp

from upi_sentinel import alerts, gold, scoring, streaming
from upi_sentinel.config import Layout

layout = Layout(spark.conf.get("upi.catalog"))


@dp.table(name="payments_payee_features", private=True, spark_conf=streaming.STATE_CONF)
def payments_payee_features():
    payments = spark.readStream.table(layout.table("silver", "payments_enriched"))
    return streaming.add_payee_features(streaming.prepare(payments))


@dp.table(
    name=layout.table("silver", "payment_features"),
    comment="What was known about each payment at the moment it was made, from earlier payments",
    cluster_by=["event_ts"],
    spark_conf=streaming.STATE_CONF,
)
def payment_features():
    return streaming.add_payer_features(spark.readStream.table("payments_payee_features"))


# Read once per update. A continuous pipeline picks up a new champion when it restarts.
mlflow.set_registry_uri("databricks-uc")
champion = scoring.load_champion(spark.conf.get("upi.model"))

if champion:  # Absent only before the first training run, which needs the features above

    @dp.table(
        name=layout.table("silver", "payment_scores"),
        comment="Risk score, decision and reasons for each payment",
        cluster_by=["event_ts"],
    )
    @dp.expect("has_score", "risk_score BETWEEN 0 AND 1")
    @dp.expect("flag_has_reason", "NOT flagged OR size(reason_codes) > 0")
    def payment_scores():
        features = spark.readStream.table(layout.table("silver", "payment_features"))
        return scoring.score_payments(features, champion)

    # No LLM in here. A separate job adds the summaries later, so alerts don't have to wait for
    # them.
    @dp.table(
        name=layout.table("gold", "alerts"),
        comment="Flagged payments for review, with the facts behind each in plain English",
        cluster_by=["event_ts"],
    )
    @dp.expect("has_explanation", "length(explanation) > 0")
    def gold_alerts():
        return alerts.build(
            spark.readStream.table(layout.table("silver", "payment_scores")),
            spark.read.table(layout.table("silver", "payment_features")),
            spark.read.table(layout.table("silver", "payments_enriched")),
        )

    @dp.materialized_view(
        name=layout.table("gold", "daily_totals"),
        comment="Payments and alerts for each Indian calendar day and payee type",
    )
    def daily_totals():
        return gold.daily_totals(
            spark.read.table(layout.table("silver", "payments")),
            spark.read.table(layout.table("gold", "alerts")),
        )

    @dp.materialized_view(
        name=layout.table("gold", "daily_reasons"),
        comment="Alerts for each day and reason. One alert has several reasons, so do not add up",
    )
    def daily_reasons():
        return gold.daily_reasons(spark.read.table(layout.table("gold", "alerts")))

    @dp.materialized_view(
        name=layout.table("gold", "merchant_risk"),
        comment="Payments, collect requests and alerts for each merchant",
    )
    def merchant_risk():
        return gold.merchant_risk(
            spark.read.table(layout.table("silver", "payments_enriched")),
            spark.read.table(layout.table("gold", "alerts")),
        )

    @dp.materialized_view(
        name=layout.table("gold", "customer_360"),
        comment="Money sent and received, devices and alerts for each customer",
    )
    def customer_360():
        return gold.customer_360(
            spark.read.table(layout.table("silver", "payments_enriched")),
            spark.read.table(layout.table("gold", "alerts")),
        )

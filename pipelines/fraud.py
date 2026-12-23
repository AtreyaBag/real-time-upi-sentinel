"""Fraud: features from each account's recent payments, then a score with reasons."""

import mlflow
from pyspark import pipelines as dp

from upi_sentinel import scoring, streaming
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

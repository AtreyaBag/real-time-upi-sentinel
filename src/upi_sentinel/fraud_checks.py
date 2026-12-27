"""Checks the features and scores, and fails if one is missing, wrong or has no reason.

With --compare-batch it also compares every feature from the stream with the batch version.
"""

import argparse

from pyspark.sql import SparkSession

from . import batch_features, checks, fraud_rules
from .config import Layout
from .streaming import FEATURES

# What each reason claims. Written separately from the scoring code, so one can catch mistakes in
# the other
CLAIMS = fraud_rules.RULES | {
    "LARGE_AMOUNT": "amount >= 5000 OR amount_zscore >= 1.5 OR amount_vs_max >= 1",
    "FAST_PAYMENTS": "sent_60m >= 3 OR minutes_since_last < 5",
    "NEW_DEVICE": "device_age_minutes < 24 * 60",
    "UNUSUAL_PLACE": "km_from_last > 100 OR away = 1",
    "PAYEE_RECEIVING_FAST": "to_merchant = 0 AND payee_received_60m >= 2",
    "RECENT_MONEY_IN": "got_amount_6h >= amount",
    "NEW_PAYEE": "new_payee = 1",
    "YOUNG_MERCHANT": "to_merchant = 1 AND merchant_age_days < 90",
    "COLLECT_REQUEST": "is_collect = 1",
    "LIMITED_KYC": "kyc_min = 1",
    "UNUSUAL_COMBINATION": "true",
}


def _same_payments(left: str, right: str) -> str:
    """Payments that are missing from one table or repeated in either."""
    return f"""
        SELECT count(*) FROM (
          SELECT txn_id, sum(l) AS l, sum(r) AS r FROM (
            SELECT txn_id, 1 AS l, 0 AS r FROM {left}
            UNION ALL SELECT txn_id, 0, 1 FROM {right})
          GROUP BY txn_id HAVING l <> 1 OR r <> 1)"""


def feature_checks(enriched: str, features: str) -> dict[str, str]:
    return {"every payment has its features once": _same_payments(enriched, features)}


def score_checks(features: str, scores: str) -> dict[str, str]:
    claims = " ".join(f"WHEN '{name}' THEN {claim}" for name, claim in CLAIMS.items())
    return {
        "every payment has one score": _same_payments(features, scores),
        "every score is between 0 and 1": f"""
            SELECT count(*) FROM {scores}
            WHERE NOT coalesce(risk_score BETWEEN 0 AND 1, false) OR isnan(risk_score)""",
        "every flag has a reason": f"""
            SELECT count(*) FROM {scores} WHERE flagged AND size(reason_codes) = 0""",
        "every reason is true for its payment": f"""
            SELECT count(*) FROM (
              SELECT txn_id, explode(reason_codes) AS reason FROM {scores})
            JOIN {features} f USING (txn_id)
            WHERE NOT coalesce(CASE reason {claims} END, false)""",
        "no reason without a flag": f"""
            SELECT count(*) FROM {scores} WHERE NOT flagged AND size(reason_codes) > 0""",
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="check_fraud", description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--compare-batch", action="store_true")
    args = parser.parse_args(argv)
    layout = Layout(args.catalog)
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    enriched, features, scores = (
        layout.table("silver", name)
        for name in ("payments_enriched", "payment_features", "payment_scores")
    )
    queries = feature_checks(enriched, features)
    if spark.catalog.tableExists(scores):
        queries |= score_checks(features, scores)
    else:
        print("SKIP  no model has been trained yet, so there are no scores")
    if args.compare_batch:
        batch = batch_features.compute(spark, spark.read.table(enriched))
        differences = batch_features.differences(
            spark, spark.read.table(features), batch, list(FEATURES)
        )
        found = {
            row.reason: row["count"] for row in differences.groupBy("reason").count().collect()
        }
        unexplained = found.pop(None, 0)
        total = spark.read.table(features).count()
        print(f"INFO  {total} payments compared, differences from late arrivals: {found}")
        queries["streamed features equal batch features"] = f"SELECT {unexplained}"
    if failed := checks.run(spark, layout, "fraud", queries):
        raise SystemExit(f"{len(failed)} checks failed: {', '.join(failed)}")

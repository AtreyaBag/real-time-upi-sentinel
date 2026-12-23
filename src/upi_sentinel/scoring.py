"""Score payments with the registered model, and say why each flagged payment was flagged."""

from dataclasses import dataclass

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from . import fraud_rules
from .streaming import FEATURES, IDENTITY

ALIAS = "champion"
MAX_REASONS = 3

# Features that tell the analyst the same thing share a reason
REASONS = {
    "UNUSUAL_AMOUNT": ["amount", "amount_zscore", "amount_vs_max"],
    "UNUSUAL_PACE": [
        "sent_1m",
        "sent_5m",
        "sent_60m",
        "sent_amount_60m",
        "payees_60m",
        "minutes_since_last",
    ],
    "NEW_DEVICE": ["device_age_minutes"],
    "UNUSUAL_PLACE": ["km_from_last", "speed_kmh", "away"],
    "PAYEE_RECEIVING_FAST": ["payee_payers_60m", "payee_received_60m", "payee_amount_60m"],
    "RECENT_MONEY_IN": ["got_payers_6h", "got_amount_6h"],
    "NEW_PAYEE": ["new_payee"],
    "YOUNG_MERCHANT": ["merchant_age_days"],
    "PAYMENT_TYPE": ["is_collect", "to_merchant"],
    "PAYER_PROFILE": ["kyc_min", "sent_30d"],
    "TIME_OF_DAY": ["hour"],
}
REASON_OF = {feature: reason for reason, features in REASONS.items() for feature in features}

_boosters = {}


@dataclass(frozen=True)
class Model:
    """Everything a worker needs, as plain text, so no worker contacts the registry."""

    text: str
    threshold: float
    version: str

    @property
    def booster(self):
        if self.text not in _boosters:
            import lightgbm

            _boosters[self.text] = lightgbm.Booster(model_str=self.text)
        return _boosters[self.text]

    def score(self, features: pd.DataFrame) -> pd.DataFrame:
        """``risk_score`` for every row, and ``model_reasons`` from the threshold up."""
        names = self.booster.feature_name()
        values = features[names].astype("float64")
        scores = self.booster.predict(values)
        reasons = [[] for _ in range(len(values))]
        flagged = [i for i, score in enumerate(scores) if score >= self.threshold]
        if flagged:
            # One number per feature: how far it pushed this score up or down. The last is the bias.
            pushes = self.booster.predict(values.iloc[flagged], pred_contrib=True)[:, :-1]
            for i, push in zip(flagged, pushes, strict=True):
                reasons[i] = explain(dict(zip(names, push, strict=True)))
        return pd.DataFrame({"risk_score": scores, "model_reasons": reasons}, index=features.index)


def explain(pushes: dict[str, float]) -> list[str]:
    """The strongest reasons for a high score. Always at least one."""
    totals = dict.fromkeys(REASONS, 0.0)
    for feature, push in pushes.items():
        totals[REASON_OF[feature]] += push
    ranked = sorted(totals, key=totals.get, reverse=True)
    return [r for r in ranked[:MAX_REASONS] if totals[r] > 0] or ranked[:1]


def load_champion(name: str) -> Model | None:
    """The version that serves now, or None if none has been registered yet.

    Any other failure is raised: a pipeline that quietly stops scoring is worse than one that fails.
    """
    import mlflow
    from mlflow.exceptions import MlflowException

    try:
        version = mlflow.MlflowClient().get_model_version_by_alias(name, ALIAS)
    except MlflowException as error:
        if error.error_code == "RESOURCE_DOES_NOT_EXIST":
            return None
        raise
    # By number, not by alias, so the threshold always belongs to the loaded model
    booster = mlflow.lightgbm.load_model(f"models:/{name}/{version.version}")
    return Model(booster.model_to_string(), float(version.tags["threshold"]), str(version.version))


def score_payments(features: DataFrame, model: Model) -> DataFrame:
    """One row for each payment: score, decision, reasons and the model version that decided."""

    @F.pandas_udf("risk_score DOUBLE, model_reasons ARRAY<STRING>")
    def scored(values: pd.DataFrame) -> pd.DataFrame:
        return model.score(values)

    return (
        features.withColumn("_scored", scored(F.struct(*FEATURES)))
        .withColumn("rule_hits", fraud_rules.hits())
        .withColumn("flagged", F.col("_scored.risk_score") >= F.lit(model.threshold))
        .select(
            *IDENTITY,
            "amount",
            "_scored.risk_score",
            "flagged",
            "rule_hits",
            # Why it was flagged: rules an analyst knows first, then the model's own reasons
            F.when(
                F.col("flagged"), F.array_distinct(F.concat("rule_hits", "_scored.model_reasons"))
            )
            .otherwise(F.array().cast("array<string>"))
            .alias("reason_codes"),
            F.lit(model.version).alias("model_version"),
            F.current_timestamp().alias("scored_at"),
        )
    )

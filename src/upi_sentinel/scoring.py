"""Score payments with the registered model, and say why each flagged payment was flagged."""

from collections.abc import Callable
from dataclasses import dataclass

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from . import fraud_rules
from .streaming import FEATURES, IDENTITY

ALIAS = "champion"
MAX_REASONS = 3


@dataclass(frozen=True)
class Reason:
    """Model features that tell the analyst the same thing, and when that thing is true.

    The condition matters because a feature can raise a score for the opposite reason. A payment to
    a person has no merchant age, and that alone makes it riskier than one to an old merchant.
    """

    features: list[str]
    is_true: Callable[[dict], bool]  # Comparisons with an unknown value (NaN) are false


REASONS = {
    "LARGE_AMOUNT": Reason(
        ["amount", "amount_zscore", "amount_vs_max"],
        lambda p: p["amount"] >= 5000 or p["amount_zscore"] >= 1.5 or p["amount_vs_max"] >= 1,
    ),
    "FAST_PAYMENTS": Reason(
        ["sent_1m", "sent_5m", "sent_60m", "sent_amount_60m", "payees_60m", "minutes_since_last"],
        lambda p: p["sent_60m"] >= 3 or p["minutes_since_last"] < 5,
    ),
    "NEW_DEVICE": Reason(["device_age_minutes"], lambda p: p["device_age_minutes"] < 1440),
    "UNUSUAL_PLACE": Reason(
        ["km_from_last", "speed_kmh", "away"],
        lambda p: p["km_from_last"] > 100 or p["away"] == 1,
    ),
    "PAYEE_RECEIVING_FAST": Reason(
        ["payee_payers_60m", "payee_received_60m", "payee_amount_60m"],
        # Normal for a shop
        lambda p: p["to_merchant"] == 0 and p["payee_received_60m"] >= 2,
    ),
    "RECENT_MONEY_IN": Reason(
        ["got_payers_6h", "got_amount_6h"], lambda p: p["got_amount_6h"] >= p["amount"]
    ),
    "NEW_PAYEE": Reason(["new_payee"], lambda p: p["new_payee"] == 1),
    "YOUNG_MERCHANT": Reason(["merchant_age_days"], lambda p: p["merchant_age_days"] < 90),
    "COLLECT_REQUEST": Reason(["is_collect", "to_merchant"], lambda p: p["is_collect"] == 1),
    "LIMITED_KYC": Reason(["kyc_min"], lambda p: p["kyc_min"] == 1),
}
# No single fact stands out, and saying so is better than inventing one
COMBINATION = "UNUSUAL_COMBINATION"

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
            payments = values.iloc[flagged].to_dict("records")
            for i, push, payment in zip(flagged, pushes, payments, strict=True):
                reasons[i] = explain(dict(zip(names, push, strict=True)), payment)
        return pd.DataFrame({"risk_score": scores, "model_reasons": reasons}, index=features.index)


def explain(pushes: dict[str, float], payment: dict[str, float]) -> list[str]:
    """The strongest reasons for a high score that are also true. Always at least one."""
    totals = {
        name: sum(pushes.get(feature, 0) for feature in reason.features)
        for name, reason in REASONS.items()
        if reason.is_true(payment)
    }
    ranked = sorted((name for name in totals if totals[name] > 0), key=totals.get, reverse=True)
    return ranked[:MAX_REASONS] or [COMBINATION]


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

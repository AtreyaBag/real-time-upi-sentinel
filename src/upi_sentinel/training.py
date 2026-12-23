"""Train the fraud model on early days, pick its threshold on later ones, test it on the last ones.

The new version becomes the champion only if it beats the simple rules on the test days.
"""

import argparse
import json
from dataclasses import dataclass

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from . import fraud_rules
from .config import Layout
from .scoring import ALIAS
from .streaming import FEATURES

DAY_MS = 86_400_000
TARGET_PRECISION = 0.9

# Left out so the model learns behaviour, not the calendar or a customer's length of history
NOT_IN_MODEL = {"hour", "sent_30d"}
MODEL_FEATURES = [f for f in FEATURES if f not in NOT_IN_MODEL]

PARAMS = {
    "objective": "binary",
    "learning_rate": 0.05,
    "num_leaves": 31,
    "min_data_in_leaf": 40,
    "feature_fraction": 0.8,
    "bagging_fraction": 0.8,
    "bagging_freq": 1,
    "lambda_l2": 5,
    "seed": 7,
    "deterministic": True,
    "force_row_wise": True,
    "num_threads": 4,
    "verbose": -1,
}


@dataclass(frozen=True)
class Split:
    """Consecutive periods. The first days are left out because accounts have no history yet."""

    warmup_days: int = 7
    valid_days: int = 5
    test_days: int = 7

    def assign(self, ts: pd.Series) -> pd.Series:
        day = (ts - ts.min()) // DAY_MS
        last = day.max() + 1
        test, valid = last - self.test_days, last - self.test_days - self.valid_days
        if valid <= self.warmup_days:
            raise ValueError(f"{last} days of payments are too few for {self}")
        part = pd.Series("train", index=ts.index)
        part[day < self.warmup_days] = "warmup"
        part[day >= valid] = "valid"
        part[day >= test] = "test"
        return part


def load_examples(spark: SparkSession, features: str, labels: str) -> pd.DataFrame:
    """Features with the true answer, in a fixed order so training is repeatable."""
    truth = spark.read.schema("txn_id STRING, pattern STRING, episode_id STRING").json(labels)
    return (
        spark.read.table(features)
        .withColumn("rule_hits", fraud_rules.hits())
        .withColumn("baseline", F.expr(f"coalesce({fraud_rules.BASELINE}, false)"))
        .withColumn("ts", F.expr("unix_millis(event_ts)"))
        .join(truth.dropDuplicates(["txn_id"]), "txn_id", "left")
        .select("txn_id", "ts", "pattern", "rule_hits", "baseline", *FEATURES)
        .toPandas()
        .sort_values(["ts", "txn_id"], ignore_index=True)
    )


def pick_threshold(scores, is_fraud, precision: float = TARGET_PRECISION) -> float:
    """The lowest score at which flagging everything above it still reaches the precision."""
    ranked = pd.DataFrame({"score": list(scores), "fraud": list(is_fraud)})
    by_score = ranked.groupby("score")["fraud"].agg(["sum", "count"]).sort_index(ascending=False)
    reached = by_score["sum"].cumsum() / by_score["count"].cumsum() >= precision
    if not reached.any():
        raise ValueError(f"No threshold reaches {precision:.0%} precision")
    return float(reached[reached].index.min())


def evaluate(flagged: pd.Series, pattern: pd.Series) -> dict:
    """Precision, recall, and the share of each fraud pattern that was caught."""
    fraud = pattern.notna()
    caught = int((flagged & fraud).sum())
    return {
        "flagged": int(flagged.sum()),
        "precision": round(caught / max(int(flagged.sum()), 1), 4),
        "recall": round(caught / max(int(fraud.sum()), 1), 4),
        "recall_by_pattern": {
            str(name): round(float(group.mean()), 4) for name, group in flagged.groupby(pattern)
        },
    }


def fit(examples: pd.DataFrame, split: Split):
    """The model and its threshold. The test days play no part in either."""
    import lightgbm

    part = split.assign(examples["ts"])
    values, fraud = examples[MODEL_FEATURES].astype("float64"), examples["pattern"].notna()
    train, valid = part == "train", part == "valid"
    booster = lightgbm.train(
        PARAMS,
        lightgbm.Dataset(values[train], fraud[train].astype(int)),
        num_boost_round=600,
        valid_sets=[lightgbm.Dataset(values[valid], fraud[valid].astype(int))],
        callbacks=[lightgbm.early_stopping(50, verbose=False)],
    )
    # Drop the trees after the best one, so every later use of the model gives the same scores
    booster = lightgbm.Booster(
        model_str=booster.model_to_string(num_iteration=booster.best_iteration)
    )
    threshold = pick_threshold(booster.predict(values[valid]), fraud[valid])
    return booster, threshold


def report(booster, threshold: float, examples: pd.DataFrame) -> dict:
    """The model next to the rules on the same payments."""
    pattern = examples["pattern"]
    scores = pd.Series(
        booster.predict(examples[booster.feature_name()].astype("float64")), examples.index
    )
    return {
        "payments": len(examples),
        "fraud": int(pattern.notna().sum()),
        "model": evaluate(scores >= threshold, pattern),
        "rules": evaluate(examples["rule_hits"].str.len() > 0, pattern),
        "baseline": evaluate(examples["baseline"].astype(bool), pattern),
    }


def beats_baseline(result: dict) -> bool:
    return all(result["model"][m] > result["baseline"][m] for m in ("precision", "recall"))


def register(booster, threshold: float, result: dict, example: pd.DataFrame, name: str) -> str:
    """Store the model with its results. It becomes the champion only if it beats the baseline."""
    import mlflow
    from mlflow.models import infer_signature

    with mlflow.start_run():
        mlflow.log_params(PARAMS | {"trees": booster.num_trees()})
        mlflow.log_metric("threshold", threshold)
        for who in ("model", "rules", "baseline"):
            for metric in ("precision", "recall"):
                mlflow.log_metric(f"test_{who}_{metric}", result[who][metric])
        mlflow.log_dict(result, "test_report.json")
        info = mlflow.lightgbm.log_model(
            booster,
            name="model",
            signature=infer_signature(example, booster.predict(example)),
            registered_model_name=name,
        )
    version, client = str(info.registered_model_version), mlflow.MlflowClient()
    client.set_model_version_tag(name, version, "threshold", repr(threshold))
    if beats_baseline(result):
        client.set_registered_model_alias(name, ALIAS, version)
    return version


def main(argv: list[str] | None = None) -> None:
    import mlflow

    parser = argparse.ArgumentParser(prog="train_model", description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--experiment", required=True, help="MLflow experiment to log to")
    args = parser.parse_args(argv)
    layout = Layout(args.catalog)
    spark = SparkSession.builder.getOrCreate()
    mlflow.set_registry_uri("databricks-uc")
    mlflow.set_experiment(args.experiment)

    examples = load_examples(
        spark, layout.table("silver", "payment_features"), f"{layout.landing_path}/labels/"
    )
    split = Split()
    booster, threshold = fit(examples, split)
    result = report(booster, threshold, examples[split.assign(examples["ts"]) == "test"])
    example = examples[MODEL_FEATURES].head(5).astype("float64")
    version = register(booster, threshold, result, example, layout.model)
    print(json.dumps({"version": version, "threshold": threshold} | result, indent=2))
    if not beats_baseline(result):
        raise SystemExit("The model does not beat the baseline, so the champion stays as it was")

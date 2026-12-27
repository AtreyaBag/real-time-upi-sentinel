"""Rules, model, scores and checks."""

import random
from datetime import UTC, datetime

import mlflow
import pandas as pd
import pytest
from pyspark.errors import AnalysisException

from upi_sentinel import checks, fraud_checks, fraud_rules, scoring, training
from upi_sentinel.config import Layout
from upi_sentinel.features import DAY
from upi_sentinel.streaming import FEATURES

LAYOUT = Layout("spark_catalog")
QUIET = dict.fromkeys(FEATURES, 0) | {
    "amount": 100.0,
    "sent_30d": 50,
    "to_merchant": 1,
    "merchant_age_days": 900.0,
    "device_age_minutes": 9000.0,
}
SCHEMA = (
    "txn_id STRING, event_ts TIMESTAMP, payer_vpa STRING, payee_vpa STRING, "
    "_ingested_at TIMESTAMP, " + ", ".join(f"{name} {kind}" for name, kind in FEATURES.items())
)


def frame(spark, rows):
    """Feature rows from changes to a quiet payment."""
    at = datetime(2026, 12, 1, tzinfo=UTC)
    values = [
        (f"t{i}", at, "a@bank", "b@biz", at, *cast(QUIET | row)) for i, row in enumerate(rows)
    ]
    return spark.createDataFrame(values, SCHEMA)


def cast(row):
    kinds = {"int": int, "double": float}
    return [None if row[f] is None else kinds[kind](row[f]) for f, kind in FEATURES.items()]


# Rules: just inside and just outside each limit

BURST = {"sent_5m": 5}
MANY = {"to_merchant": 0, "payee_payers_60m": 5}
CASH = {"got_payers_6h": 8, "amount": 2000}
DEVICE = {"device_age_minutes": 59.9, "sent_30d": 3, "amount": 5000.01}
TRAVEL = {"speed_kmh": 900.1, "km_from_last": 100.1}
COLLECT = {"is_collect": 1, "merchant_age_days": 59.9, "amount": 800.01}
CASES = [
    ({}, []),
    (BURST, ["RAPID_BURST"]),
    ({"sent_5m": 4}, []),
    (MANY, ["MANY_PAYERS"]),
    (MANY | {"payee_payers_60m": 4}, []),
    (MANY | {"to_merchant": 1}, []),
    (CASH, ["QUICK_CASH_OUT"]),
    (CASH | {"got_payers_6h": 7}, []),
    (CASH | {"amount": 1999.99}, []),
    (DEVICE, ["NEW_DEVICE_LARGE_AMOUNT"]),
    (DEVICE | {"device_age_minutes": 60}, []),
    (DEVICE | {"sent_30d": 2}, []),
    (DEVICE | {"amount": 5000}, []),
    (TRAVEL, ["IMPOSSIBLE_TRAVEL"]),
    (TRAVEL | {"speed_kmh": 900}, []),
    (TRAVEL | {"km_from_last": 100}, []),
    (COLLECT, ["NEW_MERCHANT_COLLECT"]),
    (COLLECT | {"is_collect": 0}, []),
    (COLLECT | {"merchant_age_days": 60}, []),
    (COLLECT | {"amount": 800}, []),
    (BURST | TRAVEL, ["RAPID_BURST", "IMPOSSIBLE_TRAVEL"]),
    (dict.fromkeys(FEATURES), []),  # Unknown values must not trigger a rule
]


def test_rules_at_their_limits(spark):
    found = frame(spark, [row for row, _ in CASES]).select(fraud_rules.hits().alias("r")).collect()
    assert [row.r for row in found] == [names for _, names in CASES]


def test_every_rule_is_tested():
    assert {name for _, names in CASES for name in names} == set(fraud_rules.RULES)


# Training


def examples(days=20, per_day=300, seed=1):
    """Payments where fraud means many payments in five minutes, or a sudden large amount."""
    rng, rows = random.Random(seed), []
    for i in range(days * per_day):
        kind = rng.choice([None] * 18 + ["burst", "large"])
        row = QUIET | {
            "sent_5m": rng.randrange(6, 12) if kind == "burst" else rng.randrange(0, 4),
            "amount": rng.uniform(5000, 9000) if kind == "large" else rng.uniform(10, 4000),
        }
        rows.append(
            row
            | {
                "txn_id": f"t{i:06}",
                "ts": i * DAY // per_day,
                "pattern": kind,
                "rule_hits": ["RAPID_BURST"] if row["sent_5m"] >= 5 else [],
                "baseline": row["sent_5m"] >= 5,
            }
        )
    return pd.DataFrame(rows)


SPLIT = training.Split(warmup_days=2, valid_days=4, test_days=4)


@pytest.fixture(scope="module")
def trained():
    data = examples()
    booster, threshold = training.fit(data, SPLIT)
    test_days = data[SPLIT.assign(data["ts"]) == "test"]
    return booster, threshold, training.report(booster, threshold, test_days)


def test_split_is_in_time_order_with_no_overlap():
    data = examples()
    part = SPLIT.assign(data["ts"])
    days = (data["ts"] // DAY).groupby(part).agg(["min", "max"])
    assert days.loc["warmup"].tolist() == [0, 1]
    assert days.loc["train"].tolist() == [2, 11]
    assert days.loc["valid"].tolist() == [12, 15]
    assert days.loc["test"].tolist() == [16, 19]


def test_too_few_days_are_refused():
    with pytest.raises(ValueError, match="too few"):
        SPLIT.assign(examples(days=10)["ts"])


def test_threshold_is_the_lowest_that_keeps_the_precision():
    scores, fraud = [0.9, 0.8, 0.7, 0.6, 0.5], [1, 1, 0, 1, 0]
    assert training.pick_threshold(scores, fraud, 0.75) == 0.6
    assert training.pick_threshold(scores, fraud, 1.0) == 0.8
    with pytest.raises(ValueError, match="No threshold"):
        training.pick_threshold([0.9, 0.8], [0, 0])


def test_equal_scores_are_flagged_together():
    # Half of the payments with the score 0.9 are honest, so 0.9 does not reach 100%
    with pytest.raises(ValueError, match="No threshold"):
        training.pick_threshold([0.9, 0.9], [1, 0], 1.0)


def test_evaluation_counts():
    pattern = pd.Series(["a", "a", "b", None, None])
    result = training.evaluate(pd.Series([True, False, True, True, False]), pattern)
    assert result == {
        "flagged": 3,
        "precision": 0.6667,
        "recall": 0.6667,
        "recall_by_pattern": {"a": 0.5, "b": 1.0},
    }
    assert training.evaluate(pd.Series([False]), pd.Series([None]))["precision"] == 0


def test_model_learns_and_beats_the_baseline(trained):
    _, _, result = trained
    assert result["payments"] == 1200
    # The threshold trades precision down to about 90% to catch as much as possible
    assert result["model"]["precision"] > 0.8 and result["model"]["recall"] == 1
    assert result["baseline"]["recall_by_pattern"] == {"burst": 1.0, "large": 0.0}
    # Perfect precision cannot be beaten, so this baseline keeps the champion as it is
    assert not training.beats_baseline(result)
    better = result | {"baseline": {"precision": 0.5, "recall": 0.5}}
    assert training.beats_baseline(better)


def test_training_is_repeatable(trained):
    again, threshold = training.fit(examples(), SPLIT)
    assert (again.model_to_string(), threshold) == (trained[0].model_to_string(), trained[1])


def test_the_model_sees_no_answer():
    assert not set(training.MODEL_FEATURES) & {"txn_id", "ts", "pattern", "rule_hits", "baseline"}
    assert set(training.MODEL_FEATURES) < set(FEATURES)


def test_labels_join_without_adding_payments(spark, tmp_path):
    frame(spark, [BURST, {}]).createOrReplaceTempView("labelled_features")
    line = '{"txn_id":"t0","pattern":"rapid_burst","episode_id":"e"}\n'
    (tmp_path / "a.jsonl").write_text(line)
    (tmp_path / "b.jsonl").write_text(line + line.replace("t0", "not-loaded"))
    data = training.load_examples(spark, "labelled_features", str(tmp_path))
    assert data["txn_id"].tolist() == ["t0", "t1"]
    assert data["pattern"].notna().tolist() == [True, False]
    assert data["baseline"].tolist() == [True, False]


# Registry


@pytest.fixture
def registry(tmp_path, monkeypatch):
    monkeypatch.setenv("MLFLOW_ALLOW_FILE_STORE", "true")
    mlflow.set_tracking_uri(f"file://{tmp_path}/mlflow")
    mlflow.set_registry_uri(f"file://{tmp_path}/mlflow")


def test_only_a_better_model_becomes_champion(registry, trained):
    booster, threshold, result = trained
    example = examples(1)[training.MODEL_FEATURES].head().astype("float64")
    good = result | {"baseline": {"precision": 0.5, "recall": 0.5}}
    assert scoring.load_champion("fraud") is None
    first = training.register(booster, threshold, good, example, "fraud")
    second = training.register(booster, 0.123, result, example, "fraud")
    champion = scoring.load_champion("fraud")
    assert (first, second) == ("1", "2")
    assert (champion.version, champion.threshold) == ("1", threshold)


def test_other_registry_failures_are_not_hidden(registry, monkeypatch):
    def fail(*_):
        raise mlflow.exceptions.MlflowException("no access", error_code=7)

    monkeypatch.setattr(mlflow.MlflowClient, "get_model_version_by_alias", fail)
    with pytest.raises(mlflow.exceptions.MlflowException, match="no access"):
        scoring.load_champion("fraud")


# Scoring


def test_every_model_feature_belongs_to_one_reason():
    listed = [f for reason in scoring.REASONS.values() for f in reason.features]
    assert sorted(listed) == sorted(training.MODEL_FEATURES)


def test_reasons_are_the_strongest_true_pushes():
    payment = QUIET | {"sent_60m": 3, "amount": 5000, "km_from_last": 101}
    pushes = {"sent_5m": 2.0, "sent_1m": 1.0, "amount": 2.5, "speed_kmh": 0.2}
    assert scoring.explain(pushes, payment) == ["FAST_PAYMENTS", "LARGE_AMOUNT", "UNUSUAL_PLACE"]
    assert scoring.explain(pushes | {"amount": -1}, payment) == ["FAST_PAYMENTS", "UNUSUAL_PLACE"]


def test_a_payment_to_a_person_is_never_blamed_on_a_young_merchant():
    person = QUIET | {"to_merchant": 0, "merchant_age_days": float("nan")}
    assert scoring.explain({"merchant_age_days": 3.0}, person) == ["UNUSUAL_COMBINATION"]
    young = QUIET | {"merchant_age_days": 89.9}
    assert scoring.explain({"merchant_age_days": 3.0}, young) == ["YOUNG_MERCHANT"]


NAN = float("nan")
LIMITS = [
    ("LARGE_AMOUNT", {"amount": 5000}, {"amount": 4999.99}),
    ("LARGE_AMOUNT", {"amount_zscore": 1.5}, {"amount_zscore": 1.49}),
    ("LARGE_AMOUNT", {"amount_vs_max": 1}, {"amount_vs_max": NAN}),
    ("FAST_PAYMENTS", {"sent_60m": 3}, {"sent_60m": 2}),
    ("FAST_PAYMENTS", {"minutes_since_last": 4.9}, {"minutes_since_last": 5}),
    ("NEW_DEVICE", {"device_age_minutes": 1439}, {"device_age_minutes": 1440}),
    ("UNUSUAL_PLACE", {"km_from_last": 100.1}, {"km_from_last": 100}),
    ("UNUSUAL_PLACE", {"away": 1}, {"away": NAN}),
    (
        "PAYEE_RECEIVING_FAST",
        {"to_merchant": 0, "payee_received_60m": 2},
        {"to_merchant": 0, "payee_received_60m": 1},
    ),
    (
        "PAYEE_RECEIVING_FAST",
        {"to_merchant": 0, "payee_received_60m": 2},
        {"payee_received_60m": 2},
    ),
    ("RECENT_MONEY_IN", {"got_amount_6h": 100}, {"got_amount_6h": 99.9}),
    ("NEW_PAYEE", {"new_payee": 1}, {"new_payee": NAN}),
    ("YOUNG_MERCHANT", {"merchant_age_days": 89.9}, {"merchant_age_days": 90}),
    ("COLLECT_REQUEST", {"is_collect": 1}, {}),
    ("LIMITED_KYC", {"kyc_min": 1}, {}),
]


@pytest.mark.parametrize(("name", "inside", "outside"), LIMITS)
def test_each_reason_at_its_limit(name, inside, outside):
    calm = QUIET | {"minutes_since_last": 500.0}
    assert scoring.REASONS[name].is_true(calm | inside)
    assert not scoring.REASONS[name].is_true(calm | outside)


def test_every_reason_is_tested_and_has_a_claim_to_check():
    assert {name for name, *_ in LIMITS} == set(scoring.REASONS)
    known = set(scoring.REASONS) | set(fraud_rules.RULES) | {scoring.COMBINATION}
    assert set(fraud_checks.CLAIMS) == known


def test_scores_in_spark(spark, trained):
    booster, threshold, _ = trained
    model = scoring.Model(booster.model_to_string(), threshold, "3")
    rows = [{}, {"sent_5m": 9, "sent_60m": 9}, {"amount": 8000}, dict.fromkeys(FEATURES)]
    scored = scoring.score_payments(frame(spark, rows), model).orderBy("txn_id").collect()
    assert [r.flagged for r in scored] == [False, True, True, False]
    assert all(0 <= r.risk_score <= 1 and r.model_version == "3" for r in scored)
    assert scored[0].reason_codes == [] and scored[3].reason_codes == []
    assert scored[1].reason_codes[:2] == ["RAPID_BURST", "FAST_PAYMENTS"]
    assert scored[2].rule_hits == [] and scored[2].reason_codes[0] == "LARGE_AMOUNT"


def test_a_score_equal_to_the_threshold_is_flagged_with_reasons(trained):
    row = pd.DataFrame([QUIET])
    text = trained[0].model_to_string()
    score = scoring.Model(text, 1.0, "1").score(row)["risk_score"][0]
    exact = scoring.Model(text, score, "1").score(row)
    assert exact["model_reasons"][0]


# Checks


def test_score_checks_find_each_problem(spark):
    good = [("t0", 0.9, True, ["RAPID_BURST"]), ("t1", 0.1, False, [])]
    schema = "txn_id STRING, risk_score DOUBLE, flagged BOOLEAN, reason_codes ARRAY<STRING>"
    frame(spark, [BURST, {}]).createOrReplaceTempView("feats")

    def failures(rows):
        spark.createDataFrame(rows, schema).createOrReplaceTempView("scored")
        return checks.run(spark, LAYOUT, "fraud", fraud_checks.score_checks("feats", "scored"))

    assert failures(good) == {}
    assert failures(good[:1]) == {"every payment has one score": 1}
    assert failures([*good, good[0]]) == {"every payment has one score": 1}
    for bad in (None, float("nan"), 1.1, -0.1):
        assert failures([good[0], ("t1", bad, False, [])]) == {"every score is between 0 and 1": 1}
    assert failures([("t0", 0.9, True, []), good[1]]) == {"every flag has a reason": 1}
    assert failures([good[0], ("t1", 0.1, False, ["UNUSUAL_COMBINATION"])]) == {
        "no reason without a flag": 1
    }
    for false in ("YOUNG_MERCHANT", "RAPID_BURST", "NOT_A_REASON"):
        assert failures([good[0], ("t1", 0.9, True, [false])]) == {
            "every reason is true for its payment": 1
        }


def test_check_queries_fail_loudly_when_a_table_is_missing(spark):
    with pytest.raises(AnalysisException):
        checks.run(
            spark, LAYOUT, "fraud", fraud_checks.feature_checks("absent_table", "absent_table")
        )

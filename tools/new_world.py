"""Test the model on customers, merchants and scammers it has never seen. Runs locally in 1 minute.

The test days in Databricks hold new payments from the same world. This trains the same way on one
simulated world and scores another, made with a different seed: `uv run tools/new_world.py`

With `--repeat` it trains and tests again on other months and worlds, each on its own last days.
That takes 3 minutes, and shows how much the result depends on the month that was chosen.
"""

import json
import sys
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, datetime, timedelta

import pandas as pd

from upi_sentinel import training
from upi_sentinel.features import (
    RECEIVED_HISTORY,
    Received,
    Sent,
    payee_features,
    payer_features,
)
from upi_sentinel.simulator.delivery import Window, generate
from upi_sentinel.simulator.world import CITIES, Config, World

TRAINING_SEED, NEW_SEED = 7, 8
START = datetime(2026, 11, 22, tzinfo=UTC)
# Seed, and first day. The first one is the month in dev
REPEATS = [
    (7, START),
    (7, datetime(2026, 11, 15, tzinfo=UTC)),
    (7, datetime(2026, 11, 26, tzinfo=UTC)),
    (7, datetime(2026, 12, 1, tzinfo=UTC)),
    (9, START),
    (10, START),
    (11, START),
]


def examples(seed: int, start: datetime = START) -> pd.DataFrame:
    world = World(Config(seed=seed))
    payments, labels = generate(world, Window(start, start + timedelta(days=30)))
    pattern = {label["txn_id"]: label["pattern"] for label in labels}
    merchants = {merchant.vpa: merchant for merchant in world.merchants}
    sent, received, rows = defaultdict(list), defaultdict(list), []
    for p in payments:  # In time order
        ts = round(p["event_ts"].timestamp() * 1000)
        payer, payee, success = p["payer_vpa"], p["payee_vpa"], p["status"] == "SUCCESS"
        now = Sent(ts, p["txn_id"], p["amount"], payee, p["device_id"], p["lat"], p["lon"], success)
        merchant, profile = merchants.get(payee), world.by_vpa[payer].profile_at(p["event_ts"])
        received[payee] = [r for r in received[payee] if r.ts >= ts - RECEIVED_HISTORY]
        age = (p["event_ts"] - merchant.onboarded_at).total_seconds() / 86400 if merchant else None
        rows.append(
            payer_features(now, sent[payer], received[payer])
            | payee_features(ts, received[payee])
            | {
                "txn_id": p["txn_id"],
                "ts": ts,
                "pattern": pattern.get(p["txn_id"]),
                "amount": p["amount"],
                "is_collect": int(p["txn_type"] == "COLLECT"),
                "to_merchant": int(merchant is not None),
                "kyc_min": int(profile["kyc_level"] == "MIN"),
                "away": int(CITIES[profile["home_city"]][0] != p["city"]),
                "merchant_age_days": age,
            }
        )
        sent[payer].append(now)
        received[payee].append(Received(ts, p["txn_id"], p["amount"], payer, success))
    return pd.DataFrame(rows).sort_values(["ts", "txn_id"], ignore_index=True)


def model_report(booster, threshold: float, data: pd.DataFrame) -> dict:
    scores = booster.predict(data[booster.feature_name()].astype("float64"))
    return training.evaluate(pd.Series(scores >= threshold, data.index), data["pattern"])


def repeat() -> None:
    split = training.Split()
    with ProcessPoolExecutor(4) as pool:
        months = pool.map(examples, *zip(*REPEATS, strict=True))
        for (seed, start), data in zip(REPEATS, months, strict=True):
            booster, threshold = training.fit(data, split)
            result = model_report(booster, threshold, data[split.assign(data["ts"]) == "test"])
            print(
                f"world {seed}, 30 days from {start:%d %b %Y}:",
                f"precision {result['precision']:.1%}, recall {result['recall']:.1%}",
                flush=True,
            )


def main() -> None:
    with ProcessPoolExecutor(2) as pool:
        known, new = pool.map(examples, (TRAINING_SEED, NEW_SEED))
    split = training.Split()
    booster, threshold = training.fit(known, split)
    result = {
        "threshold": threshold,
        "later days, same world": model_report(
            booster, threshold, known[split.assign(known["ts"]) == "test"]
        ),
        "new world": model_report(booster, threshold, new[split.assign(new["ts"]) != "warmup"]),
    }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    repeat() if "--repeat" in sys.argv else main()

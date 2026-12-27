"""Fraud features for one payment, using only payments made strictly before it.

No Spark in here, so the stream, the tests and the training data can all use the same functions.
Times are epoch milliseconds, and ``None`` means unknown, for example if there's no earlier
payment.
"""

import math
from collections.abc import Iterable
from typing import NamedTuple

MINUTE = 60_000
HOUR = 60 * MINUTE
DAY = 24 * HOUR
HISTORY = 30 * DAY  # How long an account's sent payments are remembered
RECEIVED_HISTORY = 6 * HOUR  # The same for received payments, to notice quick cash-outs


class Sent(NamedTuple):
    """A payment as remembered for its payer. ``txn_id`` settles the order at equal times."""

    ts: int
    txn_id: str
    amount: float
    payee: str
    device: str
    lat: float | None
    lon: float | None
    success: bool


class Received(NamedTuple):
    """A payment as remembered for its payee."""

    ts: int
    txn_id: str
    amount: float
    payer: str
    success: bool


PAYER_FEATURES = {
    "sent_1m": "int",
    "sent_5m": "int",
    "sent_60m": "int",
    "sent_amount_60m": "double",
    "payees_60m": "int",
    "sent_30d": "int",
    "amount_zscore": "double",
    "amount_vs_max": "double",
    "new_payee": "int",
    "device_age_minutes": "double",
    "minutes_since_last": "double",
    "km_from_last": "double",
    "speed_kmh": "double",
    "got_payers_6h": "int",
    "got_amount_6h": "double",
}
PAYEE_FEATURES = {
    "payee_payers_60m": "int",
    "payee_received_60m": "int",
    "payee_amount_60m": "double",
}


def distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    h = (
        math.sin((lat2 - lat1) / 2) ** 2
        + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    )
    return 2 * 6371 * math.asin(min(1.0, math.sqrt(h)))


def _paid(payments: Iterable[Sent | Received]) -> float:
    return float(sum(p.amount for p in payments if p.success))


def payee_features(ts: int, received: Iterable[Received]) -> dict:
    hour = [r for r in received if ts - HOUR <= r.ts < ts]
    return {
        "payee_payers_60m": len({r.payer for r in hour}),
        "payee_received_60m": len(hour),
        "payee_amount_60m": _paid(hour),
    }


def payer_features(now: Sent, sent: Iterable[Sent], received: Iterable[Received]) -> dict:
    past = sorted(p for p in sent if now.ts - HISTORY <= p.ts < now.ts)
    hour = [p for p in past if p.ts >= now.ts - HOUR]
    got = [r for r in received if now.ts - RECEIVED_HISTORY <= r.ts < now.ts]
    features = dict.fromkeys(PAYER_FEATURES)
    features |= {
        "sent_1m": sum(p.ts >= now.ts - MINUTE for p in hour),
        "sent_5m": sum(p.ts >= now.ts - 5 * MINUTE for p in hour),
        "sent_60m": len(hour),
        "sent_amount_60m": _paid(hour),
        "payees_60m": len({p.payee for p in hour}),
        "sent_30d": len(past),
        "got_payers_6h": len({r.payer for r in got}),
        "got_amount_6h": _paid(got),
    }
    if not past:
        return features

    logs = [math.log(p.amount) for p in past]
    mean = sum(logs) / len(logs)
    if len(logs) >= 5:
        spread = math.sqrt(sum((x - mean) ** 2 for x in logs) / len(logs))
        # Without a minimum, somebody who always pays the same amount would get a huge score
        features["amount_zscore"] = (math.log(now.amount) - mean) / max(spread, 0.3)
    same_device = [p.ts for p in past if p.device == now.device]
    features |= {
        "amount_vs_max": now.amount / max(p.amount for p in past),
        "new_payee": int(all(p.payee != now.payee for p in past)),
        "device_age_minutes": (now.ts - same_device[0]) / MINUTE if same_device else 0.0,
        "minutes_since_last": (now.ts - past[-1].ts) / MINUTE,
    }
    placed = [p for p in past if p.lat is not None and p.lon is not None]
    if placed and now.lat is not None and now.lon is not None:
        last = placed[-1]
        km = distance_km(last.lat, last.lon, now.lat, now.lon)
        hours = max(now.ts - last.ts, MINUTE) / HOUR  # At least a minute, to avoid absurd speeds
        features |= {"km_from_last": km, "speed_kmh": km / hours}
    return features

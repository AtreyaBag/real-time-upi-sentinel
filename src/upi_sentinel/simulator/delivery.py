"""Writes the events as small files, some of them late, twice or broken."""

import json
import random
import time
from collections import Counter, defaultdict
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from .fraud import fraud_day
from .payments import honest_day
from .world import CITIES, EPOCH, HORIZON, IST, World, rng_for

LATE_SHARE = 0.01
DUPLICATE_SHARE = 0.005
MALFORMED_SHARE = 0.002

BREAKAGES: dict[str, Callable[[dict], dict]] = {
    "amount_not_a_number": lambda p: p | {"amount": "N/A"},
    "amount_negative": lambda p: p | {"amount": -p["amount"]},
    "payer_missing": lambda p: {k: v for k, v in p.items() if k != "payer_vpa"},
    "bad_timestamp": lambda p: p | {"event_ts": "31/02/2026 25:61"},
}


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        if not EPOCH <= self.start < self.end <= HORIZON:
            raise ValueError(f"The window must be within {EPOCH:%Y-%m-%d} and {HORIZON:%Y-%m-%d}")

    def __contains__(self, ts: datetime) -> bool:
        return self.start <= ts < self.end


@dataclass(frozen=True)
class Event:
    arrives_at: datetime
    feed: str
    record: dict


def _iso(ts: datetime) -> str:
    return ts.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def generate(world: World, window: Window) -> tuple[list[dict], list[dict]]:
    """Payments whose event time falls in the window, in order, and the fraud labels for them."""
    payments, labels = [], []
    # A day's episodes can run past midnight, so start one day early.
    day = window.start.astimezone(IST).date() - timedelta(days=1)
    while day <= window.end.astimezone(IST).date():
        honest = honest_day(world, day)
        fraud, fraud_labels = fraud_day(world, day, honest)
        payments += [p for p in honest + fraud if p["event_ts"] in window]
        labels += fraud_labels
        day += timedelta(days=1)
    payments.sort(key=lambda p: (p["event_ts"], p["txn_id"]))
    kept = {p["txn_id"] for p in payments}
    return payments, [label for label in labels if label["txn_id"] in kept]


def deliver_payments(
    rng: random.Random, payments: list[dict], fraud_ids: set[str], new_field_from: datetime | None
) -> tuple[list[Event], Counter]:
    """Turn payments into arriving events. Fraud is never malformed, so it can always be scored."""
    events, counts = [], Counter()
    for payment in payments:
        ts = payment["event_ts"]
        record = payment | {"event_ts": _iso(ts)}
        if new_field_from and ts >= new_field_from:
            record["app_version"] = rng.choice(["5.1.0", "5.2.0", "5.2.1"])
        arrives = ts + timedelta(seconds=rng.uniform(0.2, 3))
        if rng.random() < LATE_SHARE:
            arrives = ts + timedelta(minutes=rng.uniform(5, 120))
            counts["late"] += 1
        if payment["txn_id"] not in fraud_ids and rng.random() < MALFORMED_SHARE:
            kind = rng.choice(list(BREAKAGES))
            counts[f"malformed.{kind}"] += 1
            events.append(Event(arrives, "payments", BREAKAGES[kind](record)))
            continue
        events.append(Event(arrives, "payments", record))
        if rng.random() < DUPLICATE_SHARE:
            counts["duplicates"] += 1
            again = arrives + timedelta(seconds=rng.uniform(1, 600))
            events.append(Event(again, "payments", record))
    return events, counts


def profile_events(world: World, window: Window) -> list[Event]:
    """The profile feeds: a full snapshot at the start of the window, then each change.

    ``version`` only grows, so a snapshot repeated by a later window is safe to apply again.
    """
    events = []
    for customer in world.customers:
        changes = [p for p in customer.profiles if p["updated_at"] in window]
        for i, profile in enumerate([customer.profile_at(window.start), *changes]):
            arrives = window.start if i == 0 else profile["updated_at"]
            if i > 0 and profile is customer.profile_at(window.start):
                continue
            city, updated = CITIES[profile["home_city"]][0], _iso(profile["updated_at"])
            record = profile | {"home_city": city, "updated_at": updated}
            events.append(Event(arrives, "customers", record))
    for m in world.merchants:
        if m.onboarded_at < window.end:
            record = {
                "merchant_id": m.merchant_id,
                "vpa": m.vpa,
                "name": m.name,
                "category": m.category,
                "mcc": m.mcc,
                "city": CITIES[m.city][0],
                "onboarded_at": _iso(m.onboarded_at),
                "version": 1,
                "updated_at": _iso(m.onboarded_at),
            }
            events.append(Event(max(m.onboarded_at, window.start), "merchants", record))
    return events


def _write_lines(path: Path, records: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in records))


def run(
    world: World,
    window: Window,
    landing: Path,
    *,
    file_seconds: int = 3600,
    new_field_from: datetime | None = None,
    live: bool = False,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    sleep: Callable[[float], None] = time.sleep,
) -> dict:
    """Write one window of data under ``landing`` and return its manifest.

    File names come from the window and contents from the seed, so a re-run replaces the same
    files. With ``live``, each file is written only once its events would have arrived.
    """
    payments, labels = generate(world, window)
    rng = rng_for(world.config.seed, "delivery", window.start)
    fraud_ids = {label["txn_id"] for label in labels}
    events, counts = deliver_payments(rng, payments, fraud_ids, new_field_from)
    events += profile_events(world, window)
    events.sort(key=lambda e: e.arrives_at)

    files = defaultdict(list)
    for event in events:
        bucket = int((event.arrives_at - window.start).total_seconds() // file_seconds)
        files[bucket, event.feed].append(event.record)

    stamp = f"{window.start.astimezone(UTC):%Y%m%dT%H%M%SZ}"
    for (bucket, feed), records in sorted(files.items()):
        if live:
            due = min(window.start + timedelta(seconds=(bucket + 1) * file_seconds), window.end)
            sleep(max(0.0, (due - now()).total_seconds()))
        _write_lines(landing / feed / f"{feed}-{stamp}-{bucket:06d}.jsonl", records)

    # Only for training and checks. The pipeline must not read this folder.
    _write_lines(landing / "labels" / f"labels-{stamp}.jsonl", labels)

    manifest = {
        "window_start": _iso(window.start),
        "window_end": _iso(window.end),
        "config": asdict(world.config),
        "payments": len(payments),
        "payment_rows_written": sum(e.feed == "payments" for e in events),
        "customer_rows_written": sum(e.feed == "customers" for e in events),
        "merchant_rows_written": sum(e.feed == "merchants" for e in events),
        "late": counts["late"],
        "duplicates": counts["duplicates"],
        "malformed": {kind: counts[f"malformed.{kind}"] for kind in BREAKAGES},
        "fraud_payments": dict(sorted(Counter(x["pattern"] for x in labels).items())),
        "files": len(files) + 1,
    }
    _write_lines(landing / "manifests" / f"manifest-{stamp}.json", [manifest])
    return manifest

"""Open the review app on your own computer, with eight example alerts: `uv run tools/local_demo.py`

You only need Postgres 16 or later, no Databricks and no Java. The app, the database rules and the
templates for the facts are the same as in the deployed version, but the payments are made up. It
doesn't call an LLM. The first alert has a summary from an earlier run, and the others just show
their facts. Everything is deleted when you stop it.
"""

import os
import signal
import sys
from contextlib import suppress
from pathlib import Path

import psycopg
import uvicorn

ROOT = Path(__file__).parents[1]
sys.path[:0] = [str(ROOT / "app"), str(ROOT / "tests")]

from app import create_app  # noqa: E402
from postgres import Server, add_alerts  # noqa: E402
from store import Store  # noqa: E402
from upi_sentinel import alerts, review_queue  # noqa: E402

PORT = 8000

# An accepted answer of the model to the first example's facts, see docs/gold.md
SUMMARY = (
    "The payer sent Rs 26,400 to another person at 13:07, which is far above their usual amount. "
    "This payment was made 1,178 km from their previous location, recorded just 4 minutes earlier."
)

# When, risk, pattern, amount, city, reasons and what they rest on
EXAMPLES = [
    ("2026-12-20 13:07", 0.998, "impossible_travel", 26400, "Pune", {
        "IMPOSSIBLE_TRAVEL": {"km_from_last": 1178, "speed_kmh": 17670},
        "LARGE_AMOUNT": {"amount_zscore": 4.0},
        "NEW_PAYEE": {},
    }),
    ("2026-12-20 23:42", 0.997, "rapid_burst", 1850, "Delhi", {
        "RAPID_BURST": {"sent_5m": 11},
        "NEW_PAYEE": {},
    }),
    ("2026-12-19 23:14", 0.996, "device_swap", 48900, "Jaipur", {
        "NEW_DEVICE_LARGE_AMOUNT": {"device_age_minutes": 6},
        "LARGE_AMOUNT": {"amount_vs_max": 7.3},
    }),
    ("2026-12-19 20:32", 0.995, "mule_account", 7200, "Kochi", {
        "MANY_PAYERS": {"payee_received_60m": 19, "payee_payers_60m": 18},
        "NEW_PAYEE": {},
    }),
    ("2026-12-18 15:01", 0.994, "collect_scam", 2999, "Mumbai", {
        "NEW_MERCHANT_COLLECT": {"merchant_age_days": 9},
        "NEW_PAYEE": {},
    }),
    ("2026-12-18 23:43", 0.993, "rapid_burst", 2100, "Lucknow", {
        "RAPID_BURST": {"sent_5m": 8},
    }),
    ("2026-12-17 21:50", 0.990, "device_swap", 64000, "Chennai", {
        "NEW_DEVICE_LARGE_AMOUNT": {"device_age_minutes": 0},
        "LARGE_AMOUNT": {"amount_vs_max": 3.1},
    }),
    ("2026-12-17 20:25", 0.987, "mule_account", 9400, "Indore", {
        "QUICK_CASH_OUT": {"got_payers_6h": 21, "got_amount_6h": 64350},
    }),
]  # fmt: skip


def add_examples(queue: psycopg.Connection) -> None:
    for number, (when, risk, pattern, amount, city, reasons) in enumerate(EXAMPLES, 1):
        scam = pattern == "collect_scam"
        payment = {
            "status": "SUCCESS",
            "amount": amount,
            "time": when[-5:],
            "to_merchant": scam,
            "payee_category": "fashion" if scam else None,
            "reason_codes": list(reasons),
            "km_from_last": None,
            "amount_vs_max": None,
            "amount_zscore": None,
        }
        for inputs in reasons.values():
            payment |= inputs
        facts = alerts.facts(payment)
        add_alerts(
            queue,
            f"EXAMPLE-{number}",
            event_ts=f"{when}:00+05:30",
            risk_score=risk,
            amount=amount,
            txn_type="P2M" if scam else "P2P",
            txn_status="SUCCESS",
            payer_customer_id=f"C-{number}",
            payee_category=payment["payee_category"],
            city=city,
            facts=facts,
            description=SUMMARY if number == 1 else ". ".join(facts) + ".",
            description_by="AI" if number == 1 else "RULES",
            likely_pattern=pattern,
        )


def main() -> None:
    database = Server()
    try:
        with psycopg.connect(database.conninfo(), autocommit=True) as queue:
            queue.execute("CREATE ROLE app LOGIN")
            review_queue.set_up(queue, "app")
            add_examples(queue)
        os.environ.setdefault("LOCAL_ANALYST", "you@example.com")
        print(f"\nOpen http://localhost:{PORT} in a browser. Ctrl+C stops it.\n")
        app = create_app(Store(database.conninfo("app"), retry_for=4))
        with suppress(KeyboardInterrupt):
            uvicorn.run(app, port=PORT, log_level="warning")
    finally:
        signal.signal(
            signal.SIGINT, signal.SIG_IGN
        )  # A second Ctrl+C must not leave Postgres behind
        database.remove()


if __name__ == "__main__":
    main()

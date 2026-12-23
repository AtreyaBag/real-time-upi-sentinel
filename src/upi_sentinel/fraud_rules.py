"""Fixed fraud rules: known patterns with thresholds an analyst can read and defend.

They explain flags and give the model something to beat. Each compares only the features of one
payment, and a feature that is unknown (NULL) never triggers a rule.
"""

from pyspark.sql import Column
from pyspark.sql import functions as F

RULES = {
    # Five in the last five minutes, before this one
    "RAPID_BURST": "sent_5m >= 5",
    # A person, not a shop, paid by five or more different people within an hour
    "MANY_PAYERS": "to_merchant = 0 AND payee_payers_60m >= 5",
    # Many people paid this account and the money is already leaving
    "QUICK_CASH_OUT": "got_payers_6h >= 8 AND amount >= 2000",
    # Three earlier payments, so a new customer's first device does not count
    "NEW_DEVICE_LARGE_AMOUNT": "device_age_minutes < 60 AND sent_30d >= 3 AND amount > 5000",
    # Faster than an airliner. The distance floor ignores small location errors
    "IMPOSSIBLE_TRAVEL": "speed_kmh > 900 AND km_from_last > 100",
    "NEW_MERCHANT_COLLECT": "is_collect = 1 AND merchant_age_days < 60 AND amount > 800",
}

# The four simple rules measured in phase 1, which the model has to beat
BASELINE = (
    "sent_5m >= 5 OR (to_merchant = 0 AND payee_payers_60m >= 4) "
    "OR (speed_kmh > 900 AND km_from_last > 100) "
    "OR (device_age_minutes = 0 AND sent_30d > 0 AND amount > 5000)"
)


def hits() -> Column:
    """The names of the rules that a row triggers, in the order above."""
    return F.array_compact(
        F.array(*[F.when(F.expr(rule), F.lit(name)) for name, rule in RULES.items()])
    )

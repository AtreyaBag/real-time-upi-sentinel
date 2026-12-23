"""Turn flagged payments into alerts, each with its facts in plain English.

The facts are written by fixed templates, so every alert can be read at once, with or without AI.
They are also all that the language model ever sees. They never hold a name, UPI address, phone or
account number, nor any text a sender could choose, such as a city.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

HIGH_RISK = 0.9
FLIGHT_KMH = 900  # As in the IMPOSSIBLE_TRAVEL rule

# Merchant categories come from a feed, so an unknown one is not repeated word for word
CATEGORIES = {
    "grocery",
    "restaurant",
    "transport",
    "pharmacy",
    "telecom",
    "utilities",
    "fashion",
    "electronics",
}


def _count(number: int, thing: str) -> str:
    return f"{number:,} {thing}" + "s" * (number != 1)


def _duration(minutes: float) -> str:
    if minutes < 1:
        return "less than a minute"
    if minutes < 120:
        return _count(int(minutes), "minute")
    if minutes < 2 * 1440:
        return _count(int(minutes // 60), "hour")
    return _count(int(minutes // 1440), "day")


def _ordinal(number: int) -> str:
    teens = 10 <= number % 100 <= 20
    return f"{number:,}" + ("th" if teens else {1: "st", 2: "nd", 3: "rd"}.get(number % 10, "th"))


def _payers(number: int) -> str:
    return "one payer" if number == 1 else f"{number:,} different payers"


def _burst(p: dict) -> str:
    # Counts this payment too. "11 payments before this one" was often retold as "one of 11"
    if p["sent_5m"] >= 2:
        return f"This was the payer's {_ordinal(p['sent_5m'] + 1)} payment within 5 minutes"
    if p["sent_60m"] >= 3:
        return f"This was the payer's {_ordinal(p['sent_60m'] + 1)} payment within an hour"
    return f"The payer's previous payment was {_duration(p['minutes_since_last'])} earlier"


def _payee_receiving(p: dict) -> str:
    payments = _count(p["payee_received_60m"], "payment")
    payers = _payers(p["payee_payers_60m"])
    return (
        f"Before this payment, the payee had received {payments} from {payers} in the previous hour"
    )


def _money_in(p: dict) -> str:
    payers = _payers(p["got_payers_6h"])
    return (
        f"The payer had received Rs {p['got_amount_6h']:,.0f} from {payers} in the previous 6 hours"
    )


def _device(p: dict) -> str:
    if p["device_age_minutes"] == 0:
        return "The payer had not used this device in the previous 30 days"
    return f"The payer first used this device {_duration(p['device_age_minutes'])} earlier"


def _place(p: dict) -> str:
    if (p["km_from_last"] or 0) > 100:
        earlier = _duration(p["km_from_last"] / p["speed_kmh"] * 60)
        impossible = ", too far to travel in that time" * (p["speed_kmh"] > FLIGHT_KMH)
        return (
            f"The payment was made {p['km_from_last']:,.0f} km from the payer's previous location, "
            f"recorded {earlier} earlier{impossible}"
        )
    return "The payment was made outside the payer's home city"


def _amount(p: dict) -> str:
    if (p["amount_vs_max"] or 0) >= 1.1:
        return (
            f"The amount is {p['amount_vs_max']:,.1f} times the payer's largest payment "
            "in the previous 30 days"
        )
    if (p["amount_vs_max"] or 0) >= 1:
        return "The amount is at least as high as any payment by the payer in the previous 30 days"
    if (p["amount_zscore"] or 0) >= 1.5:
        return "The amount is far above what the payer usually sends"
    return "The amount is Rs 5,000 or more"


def _merchant(p: dict) -> str:
    return f"The merchant joined {_duration(p['merchant_age_days'] * 1440)} earlier"


def _request(p: dict) -> str:
    return "The merchant requested the money and the payer approved it"


FACT_FOR = {
    "RAPID_BURST": _burst,
    "MANY_PAYERS": _payee_receiving,
    "QUICK_CASH_OUT": _money_in,
    "NEW_DEVICE_LARGE_AMOUNT": _device,
    "IMPOSSIBLE_TRAVEL": _place,
    "NEW_MERCHANT_COLLECT": _merchant,
    "LARGE_AMOUNT": _amount,
    "FAST_PAYMENTS": _burst,
    "NEW_DEVICE": _device,
    "UNUSUAL_PLACE": _place,
    "PAYEE_RECEIVING_FAST": _payee_receiving,
    "RECENT_MONEY_IN": _money_in,
    "NEW_PAYEE": lambda p: "The payer had not paid this payee in the previous 30 days",
    "YOUNG_MERCHANT": _merchant,
    "COLLECT_REQUEST": _request,
    "LIMITED_KYC": lambda p: "The payer has completed only minimum KYC",
    "UNUSUAL_COMBINATION": lambda p: (
        "No single fact stands out, but the combination of details is unusual"
    ),
}


def facts(payment: dict) -> list[str]:
    """What happened, then one fact for each reason, without repeats."""
    if payment["to_merchant"]:
        category = payment["payee_category"]
        payee = f"a {category} merchant" if category in CATEGORIES else "a merchant"
        payee = payee.replace("a electronics", "an electronics")
    else:
        payee = "another person"
    verb = "sent" if payment["status"] == "SUCCESS" else "tried to send"
    result = [f"The payer {verb} Rs {payment['amount']:,.0f} to {payee} at {payment['time']}"]
    if payment["status"] != "SUCCESS":
        result.append("The payment failed")
    if "NEW_MERCHANT_COLLECT" in payment["reason_codes"]:
        result.append(_request(payment))
    result += [FACT_FOR[reason](payment) for reason in payment["reason_codes"]]
    return list(dict.fromkeys(result))


FACT_INPUTS = [
    "reason_codes",
    "status",
    "time",
    "payee_category",
    "to_merchant",
    "sent_5m",
    "sent_60m",
    "minutes_since_last",
    "payee_received_60m",
    "payee_payers_60m",
    "got_payers_6h",
    "got_amount_6h",
    "device_age_minutes",
    "km_from_last",
    "speed_kmh",
    "amount_vs_max",
    "amount_zscore",
    "merchant_age_days",
]


def build(scores: DataFrame, features: DataFrame, enriched: DataFrame) -> DataFrame:
    """One alert for each flagged payment.

    ``scores`` may be a stream. The other two are looked up, and always hold the payment already,
    because its score was calculated from them. No language model is involved here on purpose.
    """
    known = features.select("txn_id", *[c for c in FACT_INPUTS if c in features.columns])
    details = enriched.select(
        "txn_id",
        "txn_type",
        "status",
        "payee_type",
        "payee_category",
        "payer_customer_id",
        "payee_customer_id",
        "payee_merchant_id",
        "city",
        F.expr("date_format(from_utc_timestamp(event_ts, 'Asia/Kolkata'), 'HH:mm')").alias("time"),
    )
    write_facts = F.udf(lambda payment: facts(payment.asDict()), "array<string>")
    inputs = [F.col("amount").cast("double").alias("amount"), *FACT_INPUTS]
    return (
        scores.where("flagged")
        .join(known, "txn_id")
        .join(details, "txn_id")
        .withColumn("facts", write_facts(F.struct(*inputs)))
        .select(
            "txn_id",
            "event_ts",
            F.expr(f"IF(risk_score >= {HIGH_RISK}, 'HIGH', 'MEDIUM')").alias("severity"),
            "risk_score",
            "amount",
            "txn_type",
            "status",
            "payer_vpa",
            "payee_vpa",
            "payer_customer_id",
            "payee_customer_id",
            "payee_merchant_id",
            "payee_type",
            "payee_category",
            "city",
            "rule_hits",
            "reason_codes",
            "facts",
            F.expr("concat(array_join(facts, '. '), '.')").alias("explanation"),
            "model_version",
            "scored_at",
        )
    )

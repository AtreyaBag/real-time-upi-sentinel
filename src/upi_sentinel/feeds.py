"""The three feeds: their fields, how each field is typed, and the rules they must pass."""

from dataclasses import dataclass

from . import rules

TIMESTAMP_FORMAT = r"yyyy-MM-dd\'T\'HH:mm:ss[.SSS]XXX"  # Escaped for use inside a SQL string


def _text(name: str) -> str:
    return f"trim({name})"


def _vpa(name: str) -> str:
    return f"lower(trim({name}))"  # UPI addresses are not case sensitive


def _timestamp(name: str) -> str:
    # An explicit format, because a plain cast would accept "2026" as 1 January
    return f"try_to_timestamp({name}, '{TIMESTAMP_FORMAT}')"


def _number(kind: str):
    return lambda name: f"try_cast({name} AS {kind})"


@dataclass(frozen=True)
class Feed:
    name: str
    key: str
    fields: dict  # Field name to a function that returns its typing expression
    rules: dict[str, str]

    @property
    def schema_hints(self) -> str:
        """Every known field exists in bronze as text, even before a file contains it."""
        return ", ".join(f"{field} STRING" for field in [*self.fields, "_corrupt_record"])


PAYMENTS = Feed(
    "payments",
    "txn_id",
    {
        "txn_id": _text,
        "event_ts": _timestamp,
        "txn_type": _text,
        "payer_vpa": _vpa,
        "payee_vpa": _vpa,
        "payee_type": _text,
        "amount": _number("DECIMAL(12,2)"),
        "device_id": _text,
        "city": _text,
        "lat": _number("DOUBLE"),
        "lon": _number("DOUBLE"),
        "status": _text,
        "app_version": _text,
    },
    rules.PAYMENT_RULES,
)

CUSTOMERS = Feed(
    "customers",
    "customer_id",
    {
        "customer_id": _text,
        "vpa": _vpa,
        "name": _text,
        "phone": _text,
        "account_number": _text,
        "home_city": _text,
        "kyc_level": _text,
        "version": _number("INT"),
        "updated_at": _timestamp,
    },
    rules.CUSTOMER_RULES,
)

MERCHANTS = Feed(
    "merchants",
    "merchant_id",
    {
        "merchant_id": _text,
        "vpa": _vpa,
        "name": _text,
        "category": _text,
        "mcc": _text,
        "city": _text,
        "onboarded_at": _timestamp,
        "version": _number("INT"),
        "updated_at": _timestamp,
    },
    rules.MERCHANT_RULES,
)

FEEDS = [PAYMENTS, CUSTOMERS, MERCHANTS]

"""The features as a stream, with each account's recent payments in Spark state.

It needs two steps, because a payment belongs to two accounts:

1. Group by payee: who else paid this payee in the last hour?
2. Group by account: what did the payer send before, and what did they just receive? Each payment
   goes to its payer, who gets a result, and to a personal payee, who only remembers it.

A late payment still gets the right features, from everything before it that has arrived. Payments
that were already scored without it stay as they are. You couldn't take back a real decision
either.
"""

from collections.abc import Iterable, Iterator

from pyspark.sql import DataFrame, Row
from pyspark.sql import functions as F
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from pyspark.sql.types import StructType

from .features import (
    DAY,
    HISTORY,
    HOUR,
    PAYEE_FEATURES,
    PAYER_FEATURES,
    RECEIVED_HISTORY,
    Received,
    Sent,
    payee_features,
    payer_features,
)

# Keep state a bit longer than the longest window, so a late payment still finds its history
LATENESS = DAY

SENT_STATE = (
    "ts LONG, txn_id STRING, amount DOUBLE, payee STRING, device STRING, "
    "lat DOUBLE, lon DOUBLE, success BOOLEAN"
)
RECEIVED_STATE = "ts LONG, txn_id STRING, amount DOUBLE, payer STRING, success BOOLEAN"

# Every micro-batch saves all state partitions, even the empty ones. A live batch has maybe a few
# dozen rows, so with the default number of partitions most of the time went into saving nothing.
STATE_CONF = {"spark.sql.streaming.stateStore.partitions": "8"}

# Facts known from the payment itself and from the profiles at that moment
ATTRIBUTES = {
    "amount": "CAST(amount AS DOUBLE)",
    "is_collect": "CAST(txn_type = 'COLLECT' AS INT)",
    "to_merchant": "CAST(payee_type = 'MERCHANT' AS INT)",
    "kyc_min": "CAST(payer_kyc_level = 'MIN' AS INT)",
    "away": "CAST(city <> payer_home_city AS INT)",
    "merchant_age_days": "(unix_millis(event_ts) - unix_millis(payee_onboarded_at)) / 86400000D",
    "hour": "hour(from_utc_timestamp(event_ts, 'Asia/Kolkata'))",
}
ATTRIBUTE_TYPES = {
    "amount": "double",
    "is_collect": "int",
    "to_merchant": "int",
    "kyc_min": "int",
    "away": "int",
    "merchant_age_days": "double",
    "hour": "int",
}
FEATURES = ATTRIBUTE_TYPES | PAYEE_FEATURES | PAYER_FEATURES
IDENTITY = ["txn_id", "event_ts", "payer_vpa", "payee_vpa", "_ingested_at"]


def _ddl(columns: dict[str, str]) -> str:
    return ", ".join(f"{name} {kind}" for name, kind in columns.items())


def prepare(enriched: DataFrame) -> DataFrame:
    """The few columns the state needs, plus the attributes."""
    return enriched.select(
        *IDENTITY,
        F.expr("unix_millis(event_ts)").alias("ts"),
        "device_id",
        "lat",
        "lon",
        (F.col("status") == "SUCCESS").alias("success"),
        *[
            F.expr(rule).cast(ATTRIBUTE_TYPES[name]).alias(name)
            for name, rule in ATTRIBUTES.items()
        ],
    )


class _Memory:
    """A list in state that forgets entries once no window can reach them."""

    def __init__(self, handle: StatefulProcessorHandle, name: str, schema: str, kind, keep: int):
        self.state, self.kind = handle.getListState(name, schema), kind
        self.keep = keep + LATENESS

    def load(self) -> list:
        return [self.kind(*entry) for entry in self.state.get()]

    def save(self, old: list, new: list) -> None:
        if not new:
            return
        oldest = max(entry.ts for entry in old + new) - self.keep
        if any(entry.ts < oldest for entry in old + new):
            self.state.put([tuple(entry) for entry in old + new if entry.ts >= oldest])
        else:
            self.state.appendList([tuple(entry) for entry in new])


class PayeeProcessor(StatefulProcessor):
    def init(self, handle: StatefulProcessorHandle) -> None:
        self.received = _Memory(handle, "received", RECEIVED_STATE, Received, HOUR)

    def handleInputRows(self, key, rows: Iterable[Row], timerValues) -> Iterator[Row]:
        rows = list(rows)
        old = self.received.load()
        new = [Received(r.ts, r.txn_id, r.amount, r.payer_vpa, r.success) for r in rows]
        for row in rows:
            yield Row(**row.asDict(), **payee_features(row.ts, old + new))
        self.received.save(old, new)

    def close(self) -> None:
        pass


class PayerProcessor(StatefulProcessor):
    def init(self, handle: StatefulProcessorHandle) -> None:
        self.sent = _Memory(handle, "sent", SENT_STATE, Sent, HISTORY)
        self.received = _Memory(handle, "received", RECEIVED_STATE, Received, RECEIVED_HISTORY)

    def handleInputRows(self, key, rows: Iterable[Row], timerValues) -> Iterator[Row]:
        outgoing, received = [], []
        for r in rows:
            if r.is_sender:
                payment = Sent(
                    r.ts, r.txn_id, r.amount, r.payee_vpa, r.device_id, r.lat, r.lon, r.success
                )
                outgoing.append((payment, r))
            else:
                received.append(Received(r.ts, r.txn_id, r.amount, r.payer_vpa, r.success))
        old_sent, old_received = self.sent.load(), self.received.load()
        sent = [payment for payment, _ in outgoing]
        for payment, row in outgoing:
            features = payer_features(payment, old_sent + sent, old_received + received)
            kept = {c: row[c] for c in [*IDENTITY, *ATTRIBUTES, *PAYEE_FEATURES]}
            yield Row(**kept, **features)
        self.sent.save(old_sent, sent)
        self.received.save(old_received, received)

    def close(self) -> None:
        pass


def _run(frame: DataFrame, key: str, processor: StatefulProcessor, schema: str) -> DataFrame:
    return frame.groupBy(key).transformWithState(
        statefulProcessor=processor,
        outputStructType=StructType.fromDDL(schema),
        outputMode="Append",
        # No timers. Old entries are dropped the next time the account is used
        timeMode="None",
    )


def add_payee_features(prepared: DataFrame) -> DataFrame:
    types = dict(prepared.dtypes)
    schema = {c: types[c] for c in prepared.columns} | PAYEE_FEATURES
    return _run(prepared, "payee_vpa", PayeeProcessor(), _ddl(schema))


def add_payer_features(with_payee: DataFrame) -> DataFrame:
    """One row in, one row out, although a payment to a person is also sent to its payee."""
    to_payer = F.struct(F.col("payer_vpa").alias("account"), F.lit(True).alias("is_sender"))
    to_payee = F.struct(F.col("payee_vpa").alias("account"), F.lit(False).alias("is_sender"))
    copies = F.when(F.col("to_merchant") == 1, F.array(to_payer)).otherwise(
        F.array(to_payer, to_payee)
    )
    events = with_payee.select("*", F.inline(copies))
    types = dict(with_payee.dtypes)
    schema = {c: types[c] for c in IDENTITY} | FEATURES
    return _run(events, "account", PayerProcessor(), _ddl(schema))

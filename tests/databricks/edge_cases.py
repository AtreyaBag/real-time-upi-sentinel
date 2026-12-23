"""End-to-end edge cases from bronze to fraud scores, run by the edge_cases job in the test target.

Usage: edge_cases.py CATALOG RUN_ID STAGE. The write stages drop files into the landing volume and
the verify stages check the tables. Every id contains the run id, so runs never affect each other.
"""

import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession

from upi_sentinel import alerts, summaries
from upi_sentinel.config import Layout

catalog, run_id, stage = sys.argv[1:]
layout = Layout(catalog)
spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")

PAYER, SHOP = f"payer{run_id}@simbank", f"shop{run_id}@simbiz"


def payment(name, **changes):
    return {
        "txn_id": f"{run_id}-{name}",
        "event_ts": "2026-10-01T10:00:00.000Z",
        "txn_type": "PAY",
        "payer_vpa": PAYER,
        "payee_vpa": SHOP,
        "payee_type": "MERCHANT",
        "amount": 100.5,
        "device_id": "dev-1",
        "city": "Pune",
        "lat": 18.5,
        "lon": 73.8,
        "status": "SUCCESS",
    } | changes


def customer(version, updated_at, city, **changes):
    return {
        "customer_id": f"C{run_id}",
        "vpa": PAYER,
        "name": "Test Payer",
        "phone": "+91-0000000000",
        "account_number": "SIM0",
        "home_city": city,
        "kyc_level": "FULL",
        "version": version,
        "updated_at": updated_at,
    } | changes


V1 = customer(1, "2026-01-01T00:00:00.000Z", "Pune")
V2 = customer(2, "2026-06-01T00:00:00.000Z", "Delhi")
V3 = customer(3, "2026-09-01T00:00:00.000Z", "Kochi")
MERCHANT = {
    "merchant_id": f"M{run_id}",
    "vpa": SHOP,
    "name": "Test Shop",
    "category": "grocery",
    "mcc": "5411",
    "city": "Pune",
    "onboarded_at": "2025-01-01T00:00:00.000Z",
    "version": 1,
    "updated_at": "2025-01-01T00:00:00.000Z",
}


def fraud_payment(name, minute, payer, payee, **changes):
    """A payment for the feature checks. Its accounts belong to this run and have no profile."""
    start = datetime(2026, 10, 5, 10)
    return (
        payment(
            f"fraud-{name}",
            txn_id=f"F{run_id}-{name}",
            event_ts=(start + timedelta(minutes=minute)).isoformat(timespec="milliseconds") + "Z",
            payer_vpa=f"{payer}{run_id}@simbank",
            payee_vpa=f"{payee}{run_id}@{'simbiz' if payee == 'fshop' else 'simbank'}",
            payee_type="MERCHANT" if payee == "fshop" else "PERSON",
        )
        | changes
    )


DELHI = {"city": "Delhi", "lat": 28.7, "lon": 77.1}
FRAUD_FIRST = [
    *[fraud_payment(f"burst{i}", i / 4, "burster", "fshop") for i in range(7)],
    *[fraud_payment(f"in{i}", i, f"victim{i}", "mule", amount=900) for i in range(9)],
    fraud_payment("home", 0, "flyer", "fshop"),
    fraud_payment("away", 30, "flyer", "fshop", **DELHI),
    *[fraud_payment(f"own{i}", i * 600, "swapped", "fshop") for i in range(3)],
    fraud_payment("stolen", 1801, "swapped", "fshop", amount=9000, device_id="dev-2"),
    fraud_payment("order1", 0, "late", "fshop"),
    fraud_payment("order3", 4, "late", "fshop"),
    # The same moment: neither is before the other
    fraud_payment("tie1", 0, "tied", "fshop"),
    fraud_payment("tie2", 0, "tied", "fshop"),
    fraud_payment("nowhere", 1, "tied", "fshop", lat=None, lon=None, city=None),
]
# In a later file, so these need what the stream remembered
FRAUD_SECOND = [
    fraud_payment("out", 60, "mule", "boss", amount=8000),
    fraud_payment("order2", 2, "late", "fshop"),
    fraud_payment("order4", 4.5, "late", "fshop"),
]
# Feature to expected value for each payment
FEATURES_FIRST = {
    "sent_5m": {f"burst{i}": i for i in range(7)}
    | {"order1": 0, "order3": 1, "tie1": 0, "tie2": 0, "nowhere": 2},
    "payee_payers_60m": {f"in{i}": i for i in range(9)},
    "round(km_from_last)": {"home": None, "away": 1183, "nowhere": None},
    "device_age_minutes": {"own0": None, "own1": 600, "stolen": 0},
}
FEATURES_SECOND = {
    "sent_5m": FEATURES_FIRST["sent_5m"] | {"order2": 1, "order4": 3},
    "got_payers_6h": {"out": 9},
    "got_amount_6h": {"out": 8100},
    "payee_payers_60m": FEATURES_FIRST["payee_payers_60m"],
}
# A rebuild sees order2 in its place, before order3
FEATURES_REBUILT = FEATURES_SECOND | {"sent_5m": FEATURES_SECOND["sent_5m"] | {"order3": 2}}
RULES_FIRST = {
    "burst5": ["RAPID_BURST"],
    "burst6": ["RAPID_BURST"],
    **{f"in{i}": ["MANY_PAYERS"] for i in range(5, 9)},
    "away": ["IMPOSSIBLE_TRAVEL"],
    "stolen": ["NEW_DEVICE_LARGE_AMOUNT"],
}
RULES_SECOND = RULES_FIRST | {"out": ["QUICK_CASH_OUT"]}


def write(feed, batch, lines):
    text = "".join((x if isinstance(x, str) else json.dumps(x)) + "\n" for x in lines)
    folder = Path(layout.landing_path) / feed
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"{feed}-edge-{run_id}-{batch}.jsonl").write_text(text)


def write_first():
    renamed = payment("renamed-field")
    renamed["AmountPaid"] = renamed.pop("amount")
    write(
        "payments",
        1,
        [
            payment("good"),
            payment("good"),  # Twice in one file
            "",  # Blank line
            json.dumps(payment("cut-off"))[:60],  # Broken JSON
            payment("bad-then-good", amount="N/A"),
            payment("wrong-type", amount={"value": 100}),
            renamed,
            payment("july", event_ts="2026-07-01T00:00:00.000Z"),
            payment("before-profile", event_ts="2025-12-31T23:59:59.999Z"),
            payment("boundary", event_ts="2026-09-01T00:00:00.000Z"),
            payment("unknown-parties", payer_vpa="ghost@simbank", payee_vpa="ghost@simbiz"),
            payment("mixed-case", payer_vpa=PAYER.upper()),
            payment("no-location", lat=None, lon=None, city=None),
        ],
    )
    write("payments", "1-empty", [])
    write("payments", "1-fraud", FRAUD_FIRST)
    # Version 3 arrives before version 2
    write("customers", 1, [V1, V3, V1 | {"customer_id": None}])
    write("merchants", 1, [MERCHANT, MERCHANT | {"merchant_id": f"X{run_id}", "vpa": "none"}])


def write_second():
    new_field = f"field_{run_id}"  # Never seen before, so the table must gain a column
    write(
        "payments",
        2,
        [
            payment("good"),  # Again, in a later file
            payment("bad-then-good"),
            payment("new-field", **{new_field: "x"}),
            payment("very-old", event_ts="2026-02-01T00:00:00.000Z"),
            payment("june", event_ts="2026-06-15T00:00:00.000Z"),
        ],
    )
    write("payments", "2-fraud", FRAUD_SECOND)
    write("customers", 2, [V2, V3])  # The late version, and a repeat


# Payment name to the payer city expected after enrichment
FIRST = {
    "good": "Kochi",
    "july": "Pune",  # Version 2 is not known yet
    "before-profile": None,
    "boundary": "Kochi",
    "unknown-parties": None,
    "mixed-case": "Kochi",
    "no-location": "Kochi",
}
SECOND = FIRST | {
    "bad-then-good": "Kochi",
    "new-field": "Kochi",
    "very-old": "Pune",
    "june": "Delhi",
}
REBUILT = SECOND | {"july": "Delhi"}  # A rebuild applies the late version to old payments

QUARANTINE = {
    ("bad-then-good", "valid_amount"),
    ("wrong-type", "valid_amount"),
    ("renamed-field", "valid_amount"),
}


def rows(query):
    return [tuple(r) for r in spark.sql(query).collect()]


def expect(name, actual, expected):
    print(f"{'PASS' if actual == expected else 'FAIL'}  {name}")
    if actual != expected:
        print(f"      expected {expected}\n      actual   {actual}")
        failures.append(name)


failures = []


def verify(cities, history):
    silver = layout.table("silver", "")
    mine = f"txn_id LIKE '{run_id}-%'"
    short = f"substr(txn_id, {len(run_id) + 2})"

    found = rows(f"SELECT {short} FROM {silver}payments WHERE {mine}")
    expect("clean payments, each once", sorted(found), sorted((n,) for n in cities))

    found = rows(f"SELECT {short}, payer_home_city FROM {silver}payments_enriched WHERE {mine}")
    expect("payer city at payment time", sorted(found, key=str), sorted(cities.items(), key=str))

    found = rows(f"""SELECT {short}, rule FROM {silver}payments_quarantine
                     LATERAL VIEW explode(failed_rules) AS rule WHERE {mine}""")
    expect("quarantined payments and reasons", sorted(found), sorted(QUARANTINE))

    found = rows(f"""SELECT count(*), min(received LIKE '%{run_id}%')
                     FROM {silver}payments_quarantine
                     WHERE txn_id IS NULL AND _source_file LIKE '%edge-{run_id}-%'
                       AND array_contains(failed_rules, 'parseable')""")
    expect("broken JSON is kept with its text", found, [(1, True)])

    found = rows(f"""SELECT version, home_city, date(__START_AT), date(__END_AT)
                     FROM {silver}customers WHERE customer_id = 'C{run_id}' ORDER BY version""")
    expect("customer history", [(v, c, str(s), str(e)) for v, c, s, e in found], history)

    found = rows(f"""SELECT 'customer', failed_rules FROM {silver}customers_quarantine
                     WHERE _source_file LIKE '%edge-{run_id}-%'
                     UNION ALL
                     SELECT 'merchant', failed_rules FROM {silver}merchants_quarantine
                     WHERE _source_file LIKE '%edge-{run_id}-%'""")
    expected = [("customer", ["has_customer_id"]), ("merchant", ["valid_vpa"])]
    expect("quarantined profiles", sorted(found), expected)


def verify_fraud(features, rules):
    """Exact features, and exactly the expected rules and no others, for this run's payments."""
    mine = f"txn_id LIKE 'F{run_id}-%'"
    short = f"substr(txn_id, {len(run_id) + 3})"
    for feature, expected in features.items():
        names = ", ".join(f"'{name}'" for name in expected)
        found = rows(f"""SELECT {short}, {feature} FROM {layout.table("silver", "payment_features")}
                         WHERE {mine} AND {short} IN ({names})""")
        expect(f"feature {feature}", dict(found), expected)
        expect(f"feature {feature} once for each payment", len(found), len(expected))
    found = rows(f"""SELECT {short}, rule_hits FROM {layout.table("silver", "payment_scores")}
                     WHERE {mine} AND size(rule_hits) > 0""")
    expect("rules that fired", dict(found), rules)


def verify_ai_outage():
    """The model is gone, so nothing can be summarised. Every alert must still be readable."""
    summaries.prepare(spark, layout)
    result = summaries.summarise(spark, layout, 5, "system.ai.no-such-model")
    expect("every call fails without an exception", set(result), {"FAILED"})
    found = rows(f"""SELECT count(DISTINCT a.txn_id) - count(DISTINCT d.txn_id),
                            count_if(coalesce(length(d.description), 0) = 0)
                     FROM {layout.table("gold", "alerts")} a
                     LEFT JOIN {layout.table("gold", "alert_details")} d ON a.txn_id = d.txn_id""")
    expect("every alert can still be read", found, [(0, 0)])


def verify_alerts():
    """The facts of this run's planted fraud, whether or not the model flagged it."""
    mine, short = f"txn_id LIKE 'F{run_id}-%'", f"substr(txn_id, {len(run_id) + 3})"
    flagged = rows(f"SELECT {short} FROM {layout.table('gold', 'alert_details')} WHERE {mine}")
    print(f"INFO  planted payments that the model flagged: {sorted(name for (name,) in flagged)}")
    scores = (
        spark.table(layout.table("silver", "payment_scores"))
        .where(f"{mine} AND size(rule_hits) > 0")
        .selectExpr(
            "* EXCEPT (flagged, reason_codes)", "true AS flagged", "rule_hits AS reason_codes"
        )
    )
    features = spark.table(layout.table("silver", "payment_features"))
    enriched = spark.table(layout.table("silver", "payments_enriched"))
    built = alerts.build(scores, features, enriched).selectExpr(short, "explanation").collect()
    found = {name: text for name, text in built}
    facts = {
        "burst6": "This was the payer's 7th payment within 5 minutes",
        "away": "1,183 km from the payer's previous location, recorded 30 minutes earlier, too far "
        "to travel in that time",
        "stolen": "had not used this device in the previous 30 days",
        "out": "received Rs 8,100 from 9 different payers in the previous 6 hours",
    }
    for name, text in facts.items():
        expect(f"facts of {name}", text in found.get(name, "no rule fired"), True)
    expect("at least one planted payment is an alert", bool(flagged), True)
    [(answered,)] = rows(f"""SELECT count(*) FROM {layout.table("gold", "alert_summaries")}
                             WHERE model <> 'system.ai.no-such-model' AND status <> 'FAILED'""")
    expect("the model answers again after the outage", answered > 0, True)


START_ONLY = [
    (1, "Pune", "2026-01-01", "2026-09-01"),
    (3, "Kochi", "2026-09-01", "None"),
]
FULL_HISTORY = [
    (1, "Pune", "2026-01-01", "2026-06-01"),
    (2, "Delhi", "2026-06-01", "2026-09-01"),
    (3, "Kochi", "2026-09-01", "None"),
]


def verify_first():
    verify(FIRST, START_ONLY)
    verify_fraud(FEATURES_FIRST, RULES_FIRST)


def verify_second():
    verify(SECOND, FULL_HISTORY)
    verify_fraud(FEATURES_SECOND, RULES_SECOND)
    [(value,)] = rows(f"""SELECT field_{run_id} FROM {layout.table("bronze", "payments")}
                          WHERE txn_id = '{run_id}-new-field'""")
    expect("a new field becomes a bronze column", value, "x")


SILVER = [
    "payments",
    "payments_enriched",
    "payments_quarantine",
    "customers",
    "customers_quarantine",
    "merchants",
    "merchants_quarantine",
]
# A rebuild may change the tables below, because it sees late payments and profiles in their place
FRAUD = ["payment_features", "payment_scores"]
GOLD = ["alerts", "daily_totals", "daily_reasons", "merchant_risk", "customer_360"]
MEMORY = Path(layout.landing_path) / "edge_case_fingerprints" / f"{run_id}.json"


def fingerprints():
    """Row count and content hash of each whole silver table, including simulated payments.

    Arrival columns are left out because a rebuild loads every file again. So is this run's "july"
    payment, the only one a rebuild is meant to change.
    """
    result = {}
    for name in SILVER + FRAUD + GOLD:
        table = layout.table("gold" if name in GOLD else "silver", name)
        arrival = [
            c
            for c in ("_ingested_at", "_source_file", "scored_at")
            if c in spark.table(table).columns
        ]
        columns = f"* EXCEPT ({', '.join(arrival)})" if arrival else "*"
        where = f"WHERE txn_id <> '{run_id}-july'" if name == "payments_enriched" else ""
        [(count, content)] = rows(f"""
            SELECT count(*), sum(cast(xxhash64(to_json(struct({columns}))) AS DECIMAL(38,0)))
            FROM {table} {where}""")
        result[name] = [count, str(content)]
    return result


def remember():
    verify_second()
    MEMORY.parent.mkdir(parents=True, exist_ok=True)
    MEMORY.write_text(json.dumps(fingerprints()))


def compare(names):
    now, before = fingerprints(), json.loads(MEMORY.read_text())
    for name in names:
        expect(f"{name} is unchanged", now[name], before[name])


def verify_unchanged():
    verify_second()
    compare(SILVER + FRAUD + GOLD)


def verify_rebuilt():
    verify(REBUILT, FULL_HISTORY)
    verify_fraud(FEATURES_REBUILT, RULES_SECOND)
    compare(SILVER)


stages = {
    "write_first": write_first,
    "verify_first": verify_first,
    "write_second": write_second,
    "verify_second": remember,
    "verify_ai_outage": verify_ai_outage,
    "verify_alerts": verify_alerts,
    "verify_unchanged": verify_unchanged,
    "verify_rebuilt": verify_rebuilt,
}
stages[stage]()
if failures:
    raise SystemExit(f"{len(failures)} edge cases failed: {', '.join(failures)}")

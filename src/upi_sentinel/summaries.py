"""Asks an LLM for a short summary of each high-risk alert, and checks every answer.

This runs after the pipeline, not inside it. The alert already has its facts in plain English, so
if the model is slow, down or wrong, the analyst can still work. Every attempt is stored in
``gold.alert_summaries``, but only answers that pass all checks are shown.
"""

import argparse
import json
import re
from collections import Counter
from datetime import UTC, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import Layout

MODEL = "system.ai.meta-llama-3-3-70b-instruct"
# Raise it when the prompt or the checks change. Older summaries are then written again
PROMPT_VERSION = 5
MAX_REJECTED = 2  # Answers that failed a check. The second attempt is told why
MAX_FAILED = 10  # Calls that failed, for example while the service was down
MAX_LENGTH = 500

PATTERNS = {
    "rapid_burst": "many payments from one account within minutes",
    "mule_account": "many people pay one account, which passes the money on",
    "device_swap": "a large payment from a device the payer had not used, or just began to use",
    "collect_scam": "a new merchant requests money and the payer approves",
    "impossible_travel": "payments too far apart for the time between them",
    "unclear": "none of the others fits",
}
# A pattern may be suggested only if one of the facts matches the first expression. The summary must
# then match the second, so that it does not leave out what the pattern rests on.
EVIDENCE = {
    "rapid_burst": (r"payment within", r"payments?\b.*\b(minute|hour)", "the number of payments"),
    "mule_account": (r"received .* different payers", r"\b(payers|people)\b", "the many payers"),
    "device_swap": (r"this device", r"\bdevice\b", "the device"),
    "collect_scam": (r"requested the money", r"\brequest", "that the merchant requested the money"),
    "impossible_travel": (
        r"too far to travel",
        r"(?=.*\d km\b)(?=.*(\d (minute|hour)|days? earlier|less than a minute))",
        "the distance in km and how long ago the previous location was recorded",
    ),
}

INSTRUCTIONS = """You write short alerts for a payment fraud analyst in India.
Use only the facts below. Do not add a number, a detail or an assumption that is not in them.
Do not say that the payment is fraud. Say what happened and why it is unusual, using
the figures from the most important facts.
Copy amounts and times exactly as written. If a fact covers a period, such as the previous 30 days,
name the period, and never turn it into "never", "not before" or "new". Give no period for other
facts. Payments received before this payment do not include this payment.
Answer with:
- summary: two short sentences in plain English, including the amount
- likely_pattern: the best match of these, and no other:"""

RESPONSE_FORMAT = json.dumps(
    {
        "type": "json_schema",
        "json_schema": {
            "name": "alert_summary",
            "strict": True,
            "schema": {
                "type": "object",
                "properties": {
                    "summary": {"type": "string"},
                    "likely_pattern": {"type": "string", "enum": list(PATTERNS)},
                },
                "required": ["summary", "likely_pattern"],
                "additionalProperties": False,
            },
        },
    }
)

SCHEMA = (
    "txn_id STRING, facts_key BIGINT, risk_score DOUBLE, attempt INT, "
    "status STRING, summary STRING, likely_pattern STRING, "
    "problems ARRAY<STRING>, answer STRING, prompt STRING, model STRING, prompt_version INT, "
    "created_at TIMESTAMP"
)

# Words that make a claim, and must therefore also appear in the facts in one form or another
TOPICS = {
    "device": r"\b(devices?|phones?|handsets?)\b",
    "place": r"\b(km|kilomet\w+|locations?|cit(y|ies)|distances?|travel\w*)\b",
    "kyc": r"\bkyc\b",
    "merchant": r"\b(merchants?|shops?|stores?|business\w*)\b",
    "request": r"\b(request\w*|collect\w*)\b",
    "money received": r"\b(received|incoming)\b",
    "an unpaid payee": r"\b((not|n't) (\w+ )?paid|(new|unknown|unfamiliar) (payee|recipient))\b",
    "earlier history": r"\b(30 days|usual\w*|largest|earlier|typical\w*)\b"
    r"|\bprevious(?! \d+ minutes)",
}
# "Not in the previous 30 days" is what the facts can say. "Never" and "not before" are not
ALWAYS = re.compile(
    r"\bnever\b|\bfirst[- ]time\b|(\bnot|n't)\b[^.]*\bbefore\b(?! this)", re.IGNORECASE
)
ABSENT = re.compile(r"(\bnot|n't) (\w+ )?(paid|used)\b", re.IGNORECASE)
NEW_DEVICE = re.compile(
    r"\b(new|unfamiliar|unknown)\b[^.]{0,20}\bdevice|\bdevice\b[^.]{0,20}\b(new|unfamiliar|unknown)\b",
    re.IGNORECASE,
)
# Wrong only next to a count. "Many people paid the payee, including this payer" is true
INCLUDING = re.compile(r"\d payments?\b[^.]*\bincluding\b[^.]*\b(this|payer|rs)\b", re.IGNORECASE)
HABIT = re.compile(r"\bnot (typically|usually|normally|commonly|regularly) used?\b", re.IGNORECASE)
VERDICT = re.compile(
    r"\b(confirmed|fraudulent|is (a )?(fraud|scam)|(scamm|fraudst)ers?|criminals?|stolen|hacked)\b",
    re.IGNORECASE,
)
PERSONAL = re.compile(r"@|\+91|\d{8,}")
CLOCK = re.compile(r"\b\d{1,2}:\d{2}\b")
NUMBER = re.compile(r"\d[\d,]*(?:\.\d+)?")
PERIOD = re.compile(
    r"\b(?:previous|last|past|within)(?: the| an?| last| previous)* (\d+[\s-])?(minute|hour|day)"
)
# Without "one", which is rarely a count
WORDS = ["two", "three", "four", "five", "six", "seven", "eight", "nine", "ten", "eleven", "twelve"]
WORD = re.compile(rf"\b({'|'.join(WORDS)})\b", re.IGNORECASE)


def possible_patterns(facts: list[str]) -> list[str]:
    """The patterns that at least one fact points to, and always "unclear"."""
    return [
        pattern
        for pattern in PATTERNS
        if pattern == "unclear" or any(re.search(EVIDENCE[pattern][0], fact) for fact in facts)
    ]


def make_prompt(facts: list[str], problems: list[str] | None = None) -> str:
    lines = [INSTRUCTIONS]
    for pattern in possible_patterns(facts):
        lines.append(f"  - {pattern}: {PATTERNS[pattern]}")
        if pattern in EVIDENCE:
            lines[-1] += f". The summary must then mention {EVIDENCE[pattern][2]}"
    lines += ["Facts:", *[f"- {fact}." for fact in facts]]
    if problems:
        lines.append(f"Your previous answer was rejected: {'; '.join(problems)}.")
    return "\n".join(lines)


def _numbers(text: str) -> list[str]:
    digits = [n.rstrip(",").replace(",", "") for n in NUMBER.findall(CLOCK.sub(" ", text))]
    return digits + [str(WORDS.index(word.lower()) + 2) for word in WORD.findall(text)]


def _quantities(text: str) -> list[str]:
    """Numbers with a unit, and periods such as "previous 5 minutes".

    Even a correct number can be used wrongly. "First used 7 minutes earlier" doesn't mean "in the
    previous 7 minutes".
    """
    text = text.lower().replace(",", "")
    units = [f"{n} {unit}" for n, unit in re.findall(r"\b(\d+)[\s-](minute|hour|day|km)", text)]
    periods = [f"previous {n[:-1]} {unit}" for n, unit in PERIOD.findall(text)]
    return units + periods


def _supported(number: str, known: list[str]) -> bool:
    """Equal to a number in the facts, or to one of them rounded."""
    decimals = len(number.partition(".")[2])
    return any(round(float(k), decimals) == float(number) for k in known)


def problems(answer: str | None, facts: list[str]) -> list[str]:
    """Everything that's wrong with an answer. If the list is empty, it can be shown."""
    try:
        parsed = json.loads(answer or "")
        summary, pattern = parsed["summary"].strip(), parsed["likely_pattern"]
    except (ValueError, KeyError, TypeError, AttributeError):
        return ["not in the requested format"]
    if not summary:
        return ["empty summary"]
    source, found = " ".join(facts), []
    if len(summary) > MAX_LENGTH:
        found.append("too long")
    if pattern not in PATTERNS:
        found.append("unknown pattern")
    elif pattern not in possible_patterns(facts):
        found.append(f"nothing in the facts points to {pattern}")
    elif pattern in EVIDENCE and not re.search(EVIDENCE[pattern][1], summary, re.IGNORECASE):
        found.append(f"{pattern} is suggested without mentioning {EVIDENCE[pattern][2]}")
    known = _numbers(source)
    found += [
        f"{number} is not in the facts"
        for number in dict.fromkeys(_numbers(summary))
        if not _supported(number, known)
    ]
    found += [
        f"{quantity} is not in the facts"
        for quantity in dict.fromkeys(_quantities(summary))
        if quantity not in _quantities(source)
    ]
    found += [
        f"{time} is not in the facts"
        for time in dict.fromkeys(CLOCK.findall(summary))
        if time not in source
    ]
    if known and known[0] not in _numbers(summary):  # The first fact opens with the amount
        found.append("the amount is missing")
    found += [
        f"nothing in the facts is about {topic}"
        for topic, words in TOPICS.items()
        if re.search(words, summary, re.IGNORECASE) and not re.search(words, source, re.IGNORECASE)
    ]
    if ALWAYS.search(summary) or (ABSENT.search(summary) and "30 days" not in summary):
        found.append("it says never, but the facts cover only the previous 30 days")
    if "not used this device" in source and (NEW_DEVICE.search(summary) or HABIT.search(summary)):
        found.append(
            "it calls the device new or unusual, but the facts cover only the previous 30 days"
        )
    if INCLUDING.search(summary) and "Before this payment" in source and "within" not in source:
        found.append("it counts this payment among the earlier ones")
    if VERDICT.search(summary):
        found.append("it states a verdict")
    if PERSONAL.search(summary):
        found.append("it contains what looks like personal data")
    return found


def prepare(spark: SparkSession, layout: Layout) -> None:
    """The table of attempts, and the view analysts read. Safe to repeat.

    ``facts_key`` ties a summary to the facts it was written from. If a rebuild changes an alert's
    facts, the old summary is no longer shown and the alert gets a new one. The same holds for a
    summary that passed an older, less strict version of the checks.
    """
    attempts, alerts = layout.table("gold", "alert_summaries"), layout.table("gold", "alerts")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {attempts} ({SCHEMA})")
    spark.sql(f"""
        CREATE OR REPLACE VIEW {layout.table("gold", "alert_details")} AS
        SELECT a.*,
               coalesce(s.summary, a.explanation) AS description,
               IF(s.summary IS NULL, 'RULES', 'AI') AS description_by,
               s.likely_pattern
        FROM {alerts} a
        LEFT JOIN (
          SELECT txn_id, facts_key, max_by(summary, attempt) AS summary,
                 max_by(likely_pattern, attempt) AS likely_pattern
          FROM {attempts} WHERE status = 'OK' AND prompt_version = {PROMPT_VERSION}
          GROUP BY txn_id, facts_key) s
        ON a.txn_id = s.txn_id AND xxhash64(a.facts) = s.facts_key""")


def pending(spark: SparkSession, layout: Layout, limit: int) -> list:
    """High-risk alerts still without a summary. Those never tried come first, newest first."""
    return spark.sql(f"""
        SELECT a.txn_id, xxhash64(a.facts) AS facts_key, a.risk_score, a.facts,
               a.payer_vpa, a.payee_vpa,
               coalesce(s.attempts, 0) AS attempts, s.last_problems
        FROM {layout.table("gold", "alerts")} a
        LEFT JOIN (
          SELECT txn_id, facts_key, count(*) AS attempts, count_if(status = 'OK') AS ok,
                 count_if(status IN ('REJECTED', 'BLOCKED')) AS rejected,
                 count_if(status = 'FAILED') AS failed,
                 max_by(problems, attempt) FILTER (WHERE status = 'REJECTED') AS last_problems
          FROM {layout.table("gold", "alert_summaries")}
          WHERE prompt_version = {PROMPT_VERSION}
          GROUP BY txn_id, facts_key) s
        ON a.txn_id = s.txn_id AND xxhash64(a.facts) = s.facts_key
        WHERE a.severity = 'HIGH'
          AND (s.txn_id IS NULL
               OR (s.ok = 0 AND s.rejected < {MAX_REJECTED} AND s.failed < {MAX_FAILED}))
        ORDER BY attempts, a.event_ts DESC, a.txn_id LIMIT {int(limit)}""").collect()


def ask(spark: SparkSession, prompts: dict[str, str], model: str) -> dict[str, tuple]:
    """Answer and error for each prompt. A failed call returns an error and doesn't raise."""
    if not re.fullmatch(r"[\w.\-]+", model):
        raise ValueError(f"Invalid model name: {model!r}")
    call = f"""ai_query('{model}', prompt, failOnError => false,
        responseFormat => '{RESPONSE_FORMAT}',
        modelParameters => named_struct('temperature', 0D, 'max_tokens', 300))"""
    try:
        rows = (
            spark.createDataFrame(list(prompts.items()), "txn_id STRING, prompt STRING")
            .withColumn("result", F.expr(call))
            .selectExpr("txn_id", "result.result AS answer", "result.errorMessage AS error")
            .collect()
        )
    except Exception as error:  # The whole query failed, for example because the model is gone
        return dict.fromkeys(prompts, (None, f"{type(error).__name__}: {error}"[:500]))
    return {row.txn_id: (row.answer, row.error) for row in rows}


def summarise(spark: SparkSession, layout: Layout, limit: int, model: str, ask=ask) -> Counter:
    """Try up to ``limit`` alerts once, and store what happened to each."""
    alerts = pending(spark, layout, limit)
    prompts, blocked = {}, set()
    for alert in alerts:
        prompts[alert.txn_id] = make_prompt(alert.facts, alert.last_problems)
        # There shouldn't be any personal data in the facts, but check again before anything is sent
        text = " ".join(alert.facts).lower()
        if PERSONAL.search(text) or alert.payer_vpa in text or alert.payee_vpa in text:
            blocked.add(alert.txn_id)
    sent = {txn_id: text for txn_id, text in prompts.items() if txn_id not in blocked}
    answers = ask(spark, sent, model) if sent else {}

    rows, outcomes, now = [], Counter(), datetime.now(UTC)
    for alert in alerts:
        answer, error = answers.get(alert.txn_id, (None, "No answer was returned"))
        summary = pattern = None
        prompt = prompts[alert.txn_id]
        if alert.txn_id in blocked:
            status, found, answer = "BLOCKED", ["personal data in the facts"], None
            prompt = None  # Never sent, and not copied here either
        elif error:
            status, found = "FAILED", [error]
        elif found := problems(answer, alert.facts):
            status = "REJECTED"
        else:
            status, parsed = "OK", json.loads(answer)
            summary, pattern = parsed["summary"].strip(), parsed["likely_pattern"]
        outcomes[status] += 1
        source = (alert.txn_id, alert.facts_key, alert.risk_score, alert.attempts + 1)
        rows.append(
            (*source, status, summary, pattern, found, answer, prompt, model, PROMPT_VERSION, now)
        )
    if rows:
        attempts = spark.createDataFrame(rows, SCHEMA)
        attempts.write.mode("append").saveAsTable(layout.table("gold", "alert_summaries"))
    return outcomes


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="summarise_alerts", description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--limit", type=int, default=200, help="most alerts to send in one run")
    parser.add_argument("--model", default=MODEL)
    args = parser.parse_args(argv)
    layout = Layout(args.catalog)
    spark = SparkSession.builder.getOrCreate()
    if not spark.catalog.tableExists(layout.table("gold", "alerts")):
        print("SKIP  there are no alerts yet, because no model has been trained")
        return
    prepare(spark, layout)
    result = summarise(spark, layout, args.limit, args.model)
    print(f"INFO  {sum(result.values())} alerts tried: {dict(result)}")
    if result and set(result) == {"FAILED"}:
        raise SystemExit("Every call to the model failed. The alerts themselves are not affected.")

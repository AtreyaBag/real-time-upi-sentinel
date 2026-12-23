"""Judge a sample of accepted summaries a second time, with a different model and with the labels.

The checks in ``summaries.py`` catch wrong numbers and invented topics, but not every wrong claim. A
second model reads each summary next to its facts and lists what is not supported. It can be wrong
too. Its findings are therefore printed in full for a person to settle, and it also gets summaries
with a planted error, to see how many it misses.
"""

import argparse
import json
import re

from pyspark.sql import SparkSession

from .config import Layout
from .summaries import PROMPT_VERSION

JUDGE = "system.ai.gpt-oss-120b"
MAX_TOKENS = 3000  # This model thinks first, and a lower limit cuts its answer off without an error

QUESTION = """You check summaries of suspicious payments. List every claim in the summary that the
facts do not support or that contradicts them: a wrong number, a wrong direction (who paid, who
received), an invented detail, or a wrong comparison. A paraphrase or a conclusion that follows from
the facts is fine. General words such as unusual or suspicious are fine. An empty list means that
everything is supported.
Facts:
"""

FORMAT = json.dumps(
    {
        "type": "json_schema",
        "json_schema": {
            "name": "review",
            "strict": True,
            "schema": {
                "type": "object",
                "properties": {"unsupported": {"type": "array", "items": {"type": "string"}}},
                "required": ["unsupported"],
                "additionalProperties": False,
            },
        },
    }
)


def verdict(answer: str | None) -> list[str] | None:
    """The unsupported claims, or None if the judge gave no usable answer."""
    try:
        found = json.loads(answer or "")["unsupported"]
    except (ValueError, KeyError, TypeError):
        return None
    return [str(claim) for claim in found] if isinstance(found, list) else None


def accepted(spark: SparkSession, layout: Layout, sample: int) -> list:
    """A sample that is the same on every run, chosen without looking at the content."""
    return spark.sql(f"""
        SELECT s.txn_id, s.summary, s.likely_pattern, a.facts
        FROM {layout.table("gold", "alert_summaries")} s
        JOIN {layout.table("gold", "alerts")} a
          ON a.txn_id = s.txn_id AND xxhash64(a.facts) = s.facts_key
        WHERE s.status = 'OK' AND s.prompt_version = {PROMPT_VERSION}
        ORDER BY xxhash64(s.txn_id), s.txn_id
        LIMIT {int(sample)}""").collect()


# Errors that the checks in summaries.py cannot see
PLANTED = {
    "payer and payee swapped": lambda s: re.sub(
        r"\bpay(er|ee)\b", lambda m: "payee" if m[1] == "er" else "payer", s
    ),
    "an invented link": lambda s: f"{s} The payer and the payee live at the same address.",
    "an invented outcome": lambda s: f"{s} The bank has already reversed the payment.",
    "an invented habit": lambda s: f"{s} The payer normally sends money only in the morning.",
}


def plant(rows: list) -> dict[str, tuple[str, str, list[str]]]:
    """Copies of the summaries, each with one error, and the kind of error by id."""
    kinds, result = list(PLANTED), {}
    for number, row in enumerate(rows):
        kind = kinds[number % len(kinds)]
        changed = PLANTED[kind](row.summary)
        if changed != row.summary:
            result[f"planted-{row.txn_id}"] = (kind, changed, row.facts)
    return result


def judge(spark: SparkSession, pairs: dict[str, tuple]) -> dict[str, list[str] | None]:
    """The findings for each id, from its summary and facts."""
    prompts = [
        (name, QUESTION + "\n".join(f"- {fact}." for fact in facts) + f"\nSummary: {summary}")
        for name, (summary, facts) in pairs.items()
    ]
    answers = (
        spark.createDataFrame(prompts, "txn_id STRING, prompt STRING")
        .selectExpr(
            "txn_id",
            f"""ai_query('{JUDGE}', prompt, failOnError => false, responseFormat => '{FORMAT}',
                modelParameters => named_struct('temperature', 0D, 'max_tokens', {MAX_TOKENS})
            ).result AS answer""",
        )
        .collect()
    )
    return {row.txn_id: verdict(row.answer) for row in answers}


def pattern_accuracy(spark: SparkSession, layout: Layout) -> list:
    """How often the suggested pattern is the true one. Labels are used here only to measure."""
    labels = spark.read.schema("txn_id STRING, pattern STRING").json(
        f"{layout.landing_path}/labels/"
    )
    labels.dropDuplicates(["txn_id"]).createOrReplaceTempView("review_labels")
    return spark.sql(f"""
        SELECT coalesce(l.pattern, 'honest') AS truth, count(*) AS summaries,
               avg(int(s.likely_pattern = l.pattern)) AS correct
        FROM {layout.table("gold", "alert_summaries")} s
        LEFT JOIN review_labels l ON l.txn_id = s.txn_id
        WHERE s.status = 'OK' AND s.prompt_version = {PROMPT_VERSION}
        GROUP BY 1 ORDER BY 1""").collect()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="review_summaries", description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--sample", type=int, default=200)
    parser.add_argument("--planted", type=int, default=100, help="how many also get an error")
    args = parser.parse_args(argv)
    layout = Layout(args.catalog)
    spark = SparkSession.builder.getOrCreate()

    rows = accepted(spark, layout, args.sample)
    if not rows:
        raise SystemExit("There are no accepted summaries to review")
    planted = plant(rows[: args.planted])
    pairs = {r.txn_id: (r.summary, r.facts) for r in rows}
    answers = judge(spark, pairs | {name: (text, f) for name, (_, text, f) in planted.items()})
    verdicts = {txn_id: answers[txn_id] for txn_id in pairs}
    judged = {txn_id: found for txn_id, found in verdicts.items() if found is not None}
    wrong = {txn_id: found for txn_id, found in judged.items() if found}
    print(f"{len(rows)} summaries sampled, {len(judged)} judged, {len(wrong)} with a finding")
    for row in rows:
        if row.txn_id in wrong:
            print(
                json.dumps({"facts": row.facts, "summary": row.summary, "found": wrong[row.txn_id]})
            )
    print("\nPlanted errors that the judge found")
    for kind in PLANTED:
        results = [bool(answers[name]) for name, (k, _, _) in planted.items() if k == kind]
        print(f"  {kind:26s}{sum(results)} of {len(results)}")
    print("\nSuggested pattern against the label")
    for row in pattern_accuracy(spark, layout):
        share = "" if row.correct is None else f"{row.correct:.1%} correct"
        print(f"  {row.truth:18s}{row.summaries:6d}  {share}")

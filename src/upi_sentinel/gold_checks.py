"""Checks alerts, summaries and gold totals, and fails if something is missing or doesn't add up."""

import argparse

from pyspark.sql import SparkSession

from . import checks
from .alerts import HIGH_RISK
from .config import Layout
from .summaries import PROMPT_VERSION


def alert_checks(silver: dict[str, str], alerts: str) -> dict[str, str]:
    return {
        "every flagged payment is one alert": f"""
            SELECT count(*) FROM (
              SELECT txn_id, sum(flag) AS flags, sum(alert) AS alerts FROM (
                SELECT txn_id, 1 AS flag, 0 AS alert FROM {silver["payment_scores"]} WHERE flagged
                UNION ALL SELECT txn_id, 0, 1 FROM {alerts})
              GROUP BY txn_id HAVING flags <> 1 OR alerts <> 1)""",
        "every alert explains itself without AI": f"""
            SELECT count(*) FROM {alerts}
            WHERE coalesce(size(facts), 0) < 2 OR coalesce(length(explanation), 0) = 0""",
        "severity follows the score": f"""
            SELECT count(*) FROM {alerts}
            WHERE NOT (severity <=> IF(risk_score >= {HIGH_RISK}, 'HIGH', 'MEDIUM'))""",
    }


def _equal_sums(left: str, left_sums: list[str], right: str, right_sums: list[str]) -> str:
    """0 if every sum over one table equals its partner over the other."""

    def sums(table: str, columns: list[str]) -> str:
        values = ", ".join(f"CAST(coalesce({c}, 0) AS DECIMAL(38,2))" for c in columns)
        return f"(SELECT array({values}) AS sums FROM {table})"

    return f"SELECT IF(l.sums = r.sums, 0, 1) FROM {sums(left, left_sums)} l, " + (
        f"{sums(right, right_sums)} r"
    )


def total_checks(silver: dict[str, str], gold: dict[str, str]) -> dict[str, str]:
    """Each gold table must add up to the silver payments and the alerts it covers."""
    enriched, alerts = silver["payments_enriched"], gold["alerts"]
    paid = "sum(IF(status = 'SUCCESS', amount, 0))"

    def payments_add_up(table: str, where: str) -> str:
        columns = ["payments", "amount", "successful_payments", "successful_amount"]
        return _equal_sums(
            table,
            [f"sum({c})" for c in columns],
            f"{enriched} WHERE {where}",
            ["count(*)", "sum(amount)", "count_if(status = 'SUCCESS')", paid],
        )

    def alerts_add_up(table: str, where: str) -> str:
        return _equal_sums(
            table,
            ["sum(alerts)", "sum(high_alerts)", "sum(alert_amount)"],
            f"{alerts} WHERE {where}",
            ["count(*)", "count_if(severity = 'HIGH')", "sum(amount)"],
        )

    merchant, payer = "payee_merchant_id IS NOT NULL", "payer_customer_id IS NOT NULL"
    payee = "payee_customer_id IS NOT NULL"
    return {
        "daily totals add up to silver": payments_add_up(gold["daily_totals"], "true"),
        "daily totals add up to the alerts": alerts_add_up(gold["daily_totals"], "true"),
        "merchant totals add up to silver": payments_add_up(gold["merchant_risk"], merchant),
        "merchant totals add up to the alerts": alerts_add_up(gold["merchant_risk"], merchant),
        "customer totals add up to silver": payments_add_up(gold["customer_360"], payer),
        "customer totals add up to the alerts": alerts_add_up(gold["customer_360"], payer),
        "money received adds up to silver": _equal_sums(
            gold["customer_360"],
            ["sum(received_payments)", "sum(received_amount)", "sum(received_alerts)"],
            f"{enriched} e LEFT JOIN {alerts} a USING (txn_id) WHERE e.{payee}",
            [
                "count(*)",
                "sum(IF(e.status = 'SUCCESS', e.amount, 0))",
                "count(a.severity)",
            ],
        ),
        "daily reasons add up to the alerts": f"""
            SELECT count(*) FROM (
              SELECT day, reason, sum(n) AS n FROM (
                SELECT day, reason, alerts AS n FROM {gold["daily_reasons"]}
                UNION ALL
                SELECT date(from_utc_timestamp(event_ts, 'Asia/Kolkata')), explode(reason_codes), -1
                FROM {alerts})
              GROUP BY day, reason HAVING sum(n) <> 0)""",
    }


def summary_checks(silver: dict[str, str], gold: dict[str, str]) -> dict[str, str]:
    attempts, alerts = gold["alert_summaries"], gold["alerts"]
    return {
        "analysts see every alert once, with a description": f"""
            SELECT count(*) FROM (
              SELECT a.txn_id FROM {alerts} a LEFT JOIN {gold["alert_details"]} d USING (txn_id)
              GROUP BY a.txn_id
              HAVING count(d.txn_id) <> 1 OR min(coalesce(length(d.description), 0)) = 0)""",
        "only high-risk alerts reached the model": f"""
            SELECT count(*) FROM {attempts}
            WHERE NOT coalesce(risk_score >= {HIGH_RISK}, false)""",
        "only checked answers are shown": f"""
            SELECT count(*) FROM {attempts}
            WHERE (status = 'OK') <> (summary IS NOT NULL)
               OR (status = 'OK' AND size(problems) > 0)""",
        # The name is matched as a whole word, so "Dev" does not match "device"
        "no personal data was sent to the model": f"""
            SELECT count(DISTINCT s.txn_id, s.attempt) FROM {attempts} s
            JOIN {alerts} a ON a.txn_id = s.txn_id
            LEFT JOIN {silver["customers"]} c
              ON c.customer_id IN (a.payer_customer_id, a.payee_customer_id)
            LEFT JOIN {silver["merchants"]} m ON m.merchant_id = a.payee_merchant_id
            WHERE s.prompt IS NOT NULL AND (
              s.prompt LIKE '%@%' OR s.prompt RLIKE '[0-9]{{8,}}'
              OR contains(lower(s.prompt), a.payer_vpa) OR contains(lower(s.prompt), a.payee_vpa)
              OR contains(s.prompt, c.phone) OR contains(s.prompt, c.account_number)
              OR contains(lower(s.prompt), lower(m.name))
              OR exists(split(c.name, ' '), w -> s.prompt RLIKE concat('\\\\b', w, '\\\\b')))""",
    }


def tables(layout: Layout) -> tuple[dict[str, str], dict[str, str]]:
    silver = ["payment_scores", "payments_enriched", "customers", "merchants"]
    gold = ["alerts", "alert_summaries", "alert_details"]
    gold += ["daily_totals", "daily_reasons", "merchant_risk", "customer_360"]
    return (
        {name: layout.table("silver", name) for name in silver},
        {name: layout.table("gold", name) for name in gold},
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="check_gold", description=__doc__)
    parser.add_argument("--catalog", required=True)
    layout = Layout(parser.parse_args(argv).catalog)
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    silver, gold = tables(layout)
    if not spark.catalog.tableExists(gold["alerts"]):
        print("SKIP  there are no alerts yet, because no model has been trained")
        return
    queries = alert_checks(silver, gold["alerts"]) | total_checks(silver, gold)
    if spark.catalog.tableExists(gold["alert_summaries"]):
        queries |= summary_checks(silver, gold)
        report(spark, silver, gold)
    if failed := checks.run(spark, layout, "gold", queries):
        raise SystemExit(f"{len(failed)} checks failed: {', '.join(failed)}")


def report(spark: SparkSession, silver: dict[str, str], gold: dict[str, str]) -> None:
    """The share of payments that reached the model, and how its answers fared."""
    sent, answered, tried, payments = spark.sql(f"""
        SELECT count(DISTINCT txn_id) FILTER (WHERE prompt IS NOT NULL),
               count(DISTINCT txn_id) FILTER (WHERE status IN ('OK', 'REJECTED')), count(*),
               (SELECT count(*) FROM {silver["payments_enriched"]})
        FROM {gold["alert_summaries"]}""").first()
    share = sent / max(payments, 1)
    print(f"INFO  {sent} of {payments} payments were sent to the model ({share:.2%})")
    print(f"INFO  {answered} of them got an answer")
    outcomes = spark.sql(f"""
        SELECT prompt_version, attempt, status, count(*) AS n FROM {gold["alert_summaries"]}
        GROUP BY ALL ORDER BY ALL""").collect()
    print(f"INFO  {tried} attempts so far")
    for r in outcomes:
        print(f"INFO  prompt {r.prompt_version}, attempt {r.attempt}, {r.status}: {r.n}")
    kinds = spark.sql(f"""
        SELECT regexp_replace(problem, '[0-9][0-9.:]*', 'N') AS problem, count(*) AS n
        FROM (SELECT explode(problems) AS problem FROM {gold["alert_summaries"]}
              WHERE status = 'REJECTED' AND prompt_version = {PROMPT_VERSION})
        GROUP BY ALL ORDER BY n DESC, problem LIMIT 15""").collect()
    for row in kinds:
        print(f"INFO  rejected because {row.problem}: {row.n}")

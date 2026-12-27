# Alerts and gold

Every flagged payment becomes an alert that says in plain English what happened. For the riskiest ones an LLM writes a
short summary on top, and code checks each answer before an analyst sees it.

```mermaid
flowchart LR
  s[(silver.payment_scores)] -->|flagged| a[Facts from fixed templates] --> al[(gold.alerts)]
  al -->|score 0.9 or more| ai[ai_query] --> c{Checks}
  c --> at[(gold.alert_summaries)]
  al --> v[gold.alert_details]
  at -->|accepted only| v
  e[(silver.payments_enriched)] --> t[(Gold totals)]
  al --> t
```

| Table | One row is |
|---|---|
| `gold.alerts` | A flagged payment: severity, score, reasons, facts and a full explanation |
| `gold.alert_summaries` | One attempt to summarise an alert: prompt, answer, and what was wrong with it |
| `gold.alert_details` | What an analyst reads: the alert, with its AI summary if one was accepted (a view) |
| `gold.daily_totals` | Payments and alerts of one day, for people and for merchants |
| `gold.daily_reasons` | How often one reason was given on one day |
| `gold.merchant_risk` | A merchant's payments, collect requests and alerts |
| `gold.customer_360` | A customer's payments made and received, with the alerts on both sides |

A day is a calendar day in India.

```bash
databricks bundle run refresh_lakehouse -t test -p upi-sentinel --params summaries=200
databricks bundle run review_summaries -t test -p upi-sentinel   # measure the error rate
```

`summaries` caps how many alerts one run may send to the model, and with that the cost.

## An example

The facts, from templates:

> The payer sent Rs 26,400 to another person at 13:07. The payment was made 1,178 km from the payer's
> previous location, recorded 4 minutes earlier, too far to travel in that time. The amount is far
> above what the payer usually sends. The payer had not paid this payee in the previous 30 days.

The summary that the model made from those facts:

> The payer sent Rs 26,400 to another person at 13:07, which is far above their usual amount. This
> payment was made 1,178 km from their previous location, recorded just 4 minutes earlier.

## Results for 30 days in dev

| | |
|---|---|
| Payments | 359,370 |
| Alerts | 2,938, of which 2,513 high risk |
| Sent to the model | 2,513 (0.70%) |
| High-risk alerts with an accepted summary | 2,512 |
| First answers refused by the checks | 185 (7.4%), of which 184 passed on the second try |
| Time for all 2,513 | 346 seconds, in one task |

Every gold table adds up to silver and to the alerts, down to the paisa. The check job tests that on each run. When I
ran it again without new data, no gold table changed and the model wasn't called.

### How often is a summary wrong?

| Accepted summaries | Wrong, or not supported by the facts |
|---|---|
| 100 random ones, compared one by one with their facts | 0, so the real rate is probably below 3%. 12 were clumsy |
| 200 judged by a second model | 0 |
| All 2,512, searched for phrases that had gone wrong before | 2 |

How good is that second model as a judge? I planted 100 crude errors, such as payer and payee swapped, and it found
all of them. But of 10 subtle, real errors from an earlier round it found only 3. So I don't take its word alone.

It took five rounds to get here. In the first one, 5 of 25 summaries said something that wasn't in the facts, and
mostly with correct numbers: "one of 11 payments", when 11 payments came *before* this one. Writing clearer facts
helped more than a longer prompt.

### Suggested pattern

The model also guesses the fraud pattern. It never sees the labels, so I could compare:

| True pattern | Summaries | Correct |
|---|---|---|
| `collect_scam` | 416 | 100% |
| `rapid_burst` | 1,040 | 100% |
| `mule_account` | 266 | 98.5% |
| `device_swap` | 393 | 95.7% |
| `impossible_travel` | 367 | 68.1% |
| None, an honest payment | 30 | |

The `impossible_travel` payments it missed don't mention a distance in their facts, so there was no way to know.

### Cost

The 2,513 alerts took 2,698 calls, retries included, and were billed as 15.4 DBU. That's 0.0057 DBU per call, or
1.08 US dollars altogether at a list price of 0.07 per DBU (`system.billing.usage`, 23 December 2026). Letting the
second model judge 200 summaries and 100 planted errors cost another 1.35 DBU.

## How an answer is checked

Why this runs next to the pipeline and not inside it is in [ADR 5](adr/0005-ai-summaries-beside-the-pipeline.md). An
answer is refused if:

- it isn't the JSON I asked for, or is empty or too long
- a number, time, distance or period isn't in the facts ("first used 7 minutes earlier" doesn't allow "in the
  previous 7 minutes")
- it brings up something no fact is about, like a device or a city
- it says "never", "not before" or "new device", when the facts only cover 30 days
- it suggests a pattern that no fact points to, or leaves out the fact behind the pattern
- it gives a verdict like "this is fraud", or contains something that looks like personal data

It then gets one more try, with the reason in the prompt. If that fails too, the analyst sees the facts.

## Edge cases

All of these have local tests. The ones with a star also run on Databricks, in the `edge_cases` job.

| Case | Result |
|---|---|
| The model is gone * | Every alert can still be read, and the calls are tried again on the next run |
| Empty, cut-off or invented answer | Refused, and the facts are shown |
| Answer refused twice | Not tried again. The facts are shown |
| Outage over several runs | Up to 10 failed calls for each alert, which do not use up the two tries for an answer |
| Personal data in a fact | The alert is not sent, and the attempt is recorded without the prompt |
| Unknown merchant category, for example with instructions for the model | Written as "a merchant" |
| Score exactly 0.9 | High risk |
| Payment one second before midnight in India | Counted on that day |
| Failed payment | Counted as a payment, but not as money moved |
| Unknown payer or payee | In the daily totals and the alerts, but in no customer or merchant total |
| A rebuild changes an alert's facts | The old summary is no longer shown, and a new one is written |
| The checks become stricter | The same |
| No new payments * | All gold tables identical, and no call to the model |

## Limits

- The checks catch most errors, not all of them. An analyst should decide from the facts, which are always right there
  in the same row.
- `alerts` is written once per payment. After a full refresh of `payment_scores`, `gold.alerts` needs one too: `bundle
  run lakehouse` takes `--full-refresh table:<catalog>.gold.alerts`.
- A payment to an unknown person or shop isn't in any profile total, so those tables add up to less than the daily
  totals. The check job compares each table with the payments it covers.
- `edge_cases` checks the facts of four planted frauds, but the model only flags one of them, the burst.

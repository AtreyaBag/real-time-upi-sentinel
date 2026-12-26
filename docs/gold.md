# Alerts and gold

Every flagged payment becomes an alert with its facts in plain English. A language model then writes
a short summary for the riskiest ones, and code checks every answer before an analyst sees it.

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

Days are Indian calendar days.

```bash
databricks bundle run refresh_lakehouse -t test -p upi-sentinel --params summaries=200
databricks bundle run review_summaries -t test -p upi-sentinel   # measure the error rate
```

`summaries` is the most alerts that one run may send to the model, which caps the cost.

## An example

Facts, written by templates:

> The payer sent Rs 26,400 to another person at 13:07. The payment was made 1,178 km from the payer's
> previous location, recorded 4 minutes earlier, too far to travel in that time. The amount is far
> above what the payer usually sends. The payer had not paid this payee in the previous 30 days.

Summary, written by the model from those facts alone:

> The payer sent Rs 26,400 to another person at 13:07, which is far above their usual amount. This
> payment was made 1,178 km from their previous location, recorded just 4 minutes earlier.

## Results for 30 days in dev

| | |
|---|---|
| Payments | 359,370 |
| Alerts | 2,938, of which 2,513 high risk |
| Payments sent to the model | 2,513 (0.70%) |
| High-risk alerts with an accepted summary | 2,512 |
| First answers refused by the checks | 185 (7.4%), of which 184 passed on the second try |
| Time for 2,513 summaries | 346 seconds, in one task |

Every gold table adds up to silver and to the alerts, to the paisa. The check job tests this on every
run. A run without new data changed no gold table and made no call to the model.

### How often a summary is wrong

| Accepted summaries | Wrong or unsupported |
|---|---|
| 100 read one by one against their facts, chosen at random | 0 (so the true rate is likely below 3%). Another 12 were clumsy |
| 200 judged by a second model | 0 |
| All 2,512 searched for wordings that went wrong before | 2 |

The second model found all 100 crude errors planted to test it, such as payer and payee swapped. Of 10
subtle real errors in an earlier round it found only 3. Its verdict alone is therefore not proof.

This took five rounds. In the first, 5 of 25 summaries claimed something that the facts did not
support, mostly with correct numbers: "one of 11 payments" where 11 came *before* this one. Clearer
facts fixed more than a longer prompt did.

### Suggested pattern

The model also names the likely fraud pattern. Compared with the labels, which it never sees:

| True pattern | Summaries | Correct |
|---|---|---|
| `collect_scam` | 416 | 100% |
| `rapid_burst` | 1,040 | 100% |
| `mule_account` | 266 | 98.5% |
| `device_swap` | 393 | 95.7% |
| `impossible_travel` | 367 | 68.1% |
| None, an honest payment | 30 | |

The missed `impossible_travel` payments have no distance in their facts, so the pattern cannot be known
from them.

### Cost

All 2,513 alerts were billed 15.4 DBU for 2,698 calls, retries included. That is 0.0057 DBU a call, or
1.08 US dollars in total at a list price of 0.07 a DBU (`system.billing.usage`, 23 December 2026).
Judging 200 summaries and 100 planted errors with the second model took another 1.35 DBU.

## How an answer is checked

Why the summaries are kept outside the pipeline is in
[ADR 5](adr/0005-ai-summaries-beside-the-pipeline.md). An answer is refused if any of these is true:

- It is not the requested JSON, is empty or too long.
- A number, time, distance or period is not in the facts. "First used 7 minutes earlier" does not
  allow "in the previous 7 minutes".
- It mentions a topic that no fact is about, such as a device or a city.
- It says "never", "not before" or "new device" where the facts cover only 30 days.
- It suggests a pattern that no fact points to, or leaves out the fact the pattern rests on.
- It gives a verdict, such as "this is fraud", or holds something that looks like personal data.

A refused answer gets one more try, with the reason in the prompt. After that the analyst sees the
facts instead.

## Edge cases

Local tests cover each check. The `edge_cases` job in the test target runs those marked with a star on
Databricks.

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

- The checks and the review find most errors, not all. An analyst should decide from the facts, which
  are always in the same row.
- `alerts` is written once for each payment. If `payment_scores` is fully refreshed, `gold.alerts` must
  be too. `bundle run lakehouse` takes `--full-refresh table:<catalog>.gold.alerts`.
- A payment to an unknown person or shop appears in no profile total, so those tables add up to less
  than the daily totals. The check job compares each table with the payments it covers.
- `edge_cases` checks the facts of four planted frauds, but the model flags only the burst among them.

# Alerts and gold

Every flagged payment becomes an alert with its facts in plain English. A language model then writes a
short summary for the riskiest ones, and code checks every answer before an analyst sees it.

```mermaid
flowchart LR
  s[(silver.payment_scores)] -->|flagged| a[Facts from fixed templates] --> al[(gold.alerts)]
  al -->|score 0.9 or more| ai[ai_query] --> c{Checks}
  c -->|accepted or rejected| at[(gold.alert_summaries)]
  al --> v[gold.alert_details]
  at -->|accepted only| v
  e[(silver.payments_enriched)] --> t[(Gold totals)]
  al --> t
```

| Table | One row is |
|---|---|
| `gold.alerts` | A flagged payment: severity, score, reasons, facts and a full explanation without AI |
| `gold.alert_summaries` | One attempt to summarise an alert: prompt, answer, and what was wrong with it |
| `gold.alert_details` | What an analyst reads: the alert, with the AI summary if one was accepted (a view) |
| `gold.daily_totals` | Payments and alerts of a day, payment type and payee type |
| `gold.daily_reasons` | How often each reason was given on a day |
| `gold.merchant_risk` | A merchant's payments, alerts and alert rate |
| `gold.customer_360` | A customer's payments made and received, with alerts on both sides |

Days are Indian calendar days. `refresh_lakehouse` updates all of it:

```bash
databricks bundle run refresh_lakehouse -t dev -p upi-sentinel --params summaries=200
databricks bundle run review_summaries -t dev -p upi-sentinel   # measure the error rate
```

`summaries` is the most alerts one run may send to the model, which caps the cost.

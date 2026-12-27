# ADR 5: AI summaries run next to the pipeline, not inside it

Status: accepted, December 2026

## Context

An analyst shouldn't have to read raw features. An LLM can turn them into two sentences, but it can also be slow,
down or wrong. The worst case is an invented detail: in a fraud alert, that could get an honest customer blocked.

`ai_query` does work inside a Lakeflow pipeline, so I had three options:

| Option | Problem |
|---|---|
| Call the model where the alert is created | Every alert waits for it. One unknown model name fails the whole query, even with `failOnError => false` |
| A second streaming table for summaries | Alerts are safe, but a failed row is never retried and nothing caps the cost |
| A job after the pipeline | Summaries arrive a few minutes after the alerts |

## Decision

I went with the job.

- An alert is complete without AI. Templates turn its reasons into facts in plain English, and those are stored
  with the alert.
- The job only takes high-risk alerts (score 0.9 or more), up to a limit per run, and keeps every attempt. Failed
  calls are retried on later runs. A rejected answer gets one more try, with the reason for the rejection in the
  prompt.
- The model sees nothing but the facts. There's no name, UPI address, phone, account number or city in them. City
  and merchant category come from outside, so somebody could hide instructions for the model there. That's why
  categories must be on a fixed list and the city is left out.
- Code checks every answer before anyone sees it. Numbers, times and topics must be in the facts, the amount must
  be there, and verdicts like "this is fraud" are refused.
- Analysts read `gold.alert_details`. It shows the summary if there's a good one, the facts if not, and says which
  one it is.

## Consequences

- Whatever happens to the model, it can't delay, hide or change an alert.
- No error doesn't mean the answer is good. In my trial, cut-off and invented answers came back without any error.
- The checks catch wrong numbers and invented topics, but not every wrong sentence. So a sample gets judged a
  second time, and the error rate is in [Alerts and gold](../gold.md).
- A summary belongs to the facts it was written from. If a rebuild changes them, the old summary disappears.

# ADR 5: Write AI summaries beside the pipeline, not in it

Status: accepted, December 2026

## Context

Analysts should read a short explanation instead of raw features. A language model can write one, but
it can be slow, unavailable or wrong. It may also invent details, and an invented detail in a fraud
alert could block an honest customer. `ai_query` runs inside a Lakeflow pipeline too, so the options
were:

| Option | Problem |
|---|---|
| Call the model in the alert table's flow | Every alert waits for it. An unknown model name fails the whole query, even with `failOnError => false` |
| A second streaming table for summaries | Alerts are safe, but a failed row is never tried again, and nothing caps the cost |
| A job that runs after the pipeline | Summaries come a few minutes later than alerts |

## Decision

- **The alert is complete without AI.** Fixed templates turn its reasons into facts in plain English
  and store them with the alert.
- **A separate job writes summaries** for high-risk alerts only (score of 0.9 or more), up to a limit
  for each run. It keeps every attempt. A failed call is tried again on later runs, and a rejected
  answer once more, with the reason for the rejection in the prompt.
- **The model sees only the facts.** They hold no name, UPI address, phone, account number or city.
  City and merchant category come from outside, so free text there could carry instructions to the
  model. Categories must be on a fixed list, and the city is left out.
- **Every answer is checked by code before anyone sees it.** Each number, time and topic must be in
  the facts, the amount must be present, and a verdict such as "this is fraud" is refused.
- Analysts read `gold.alert_details`, which shows the summary if there is a good one and the facts
  otherwise, and says which of the two it is.

## Consequences

- No failure of the model can delay, hide or change an alert.
- An answer with no error is not trusted. In the trial, cut-off and invented answers came back without
  one.
- The checks find wrong numbers and invented topics, not every wrong statement. A sample is therefore
  judged a second time, and the error rate is published in [Alerts and gold](../gold.md).
- A summary belongs to the facts it was written from. If a rebuild changes the facts, the old summary
  is no longer shown.

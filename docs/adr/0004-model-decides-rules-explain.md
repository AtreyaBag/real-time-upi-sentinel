# ADR 4: The model decides, the rules explain

Status: accepted, December 2026

## Context

Six fixed rules and a LightGBM model both judge each payment. Rules are easy to explain but catch
less and raise more false alarms. On the validation days:

| Flag when | Precision | Recall |
|---|---|---|
| The model says so | 90% | 90% |
| A rule fires | 58% | 79% |
| Either one | 60% | 93% |

## Decision

- A payment is flagged when its model score reaches the threshold.
- Rules that fire are stored for every payment. On a flagged payment they come first in
  `reason_codes`, followed by up to three reasons from the model.
- The model's reasons are its own feature contributions (SHAP values from LightGBM), grouped into
  terms an analyst understands. A term is given only if it is true for that payment. If none is, the
  reason is `UNUSUAL_COMBINATION`, so every flag has a reason even when no rule fired.
- The threshold is the lowest score that keeps 90% precision on the validation days.
- A new model becomes the `champion` only if it beats the simple baseline rules on the test days.

## Consequences

- A rule that fires alone does not raise an alert. It stays visible in `rule_hits`.
- The threshold is stored with the model version, so the two can never be mixed up.
- The pipeline reads the champion when it starts. A triggered run always uses the newest one, and a
  continuous run needs a restart.
- Each score records its model version. Older payments keep the score they were given.

## What went wrong first

The first version named the features with the largest contributions and nothing more. Every flagged
payment then carried the reason `YOUNG_MERCHANT`, although 83% of them went to a person. The model
had learned that established merchants are safe, so *having no merchant age* raised the score. A
large contribution shows that a value mattered, not that the value is high. Each reason now has a
condition, and the check job tests every reason against the payment's features.

# ADR 4: The model decides, the rules explain

Status: accepted, December 2026

## Context

Every payment is judged twice, by six fixed rules and by a LightGBM model. Rules are easy to explain, but they
catch less and raise more false alarms. On the validation days it looked like this:

| Flag when | Precision | Recall |
|---|---|---|
| The model says so | 90% | 90% |
| A rule fires | 58% | 79% |
| Either one | 60% | 93% |

## Decision

- Only the model flags a payment, when the score reaches the threshold.
- Rules that fire are stored for every payment. On a flagged one they come first in `reason_codes`, followed by
  up to three reasons from the model.
- The model's reasons are its feature contributions (SHAP values from LightGBM), grouped into words an analyst
  understands. A reason is only given if it's true for that payment. If nothing is left, it says
  `UNUSUAL_COMBINATION`, so there is always a reason.
- The threshold is the lowest score that still has 90% precision on the validation days.
- A new model becomes `champion` only if it beats the simple baseline rules on the test days.

## Consequences

- A rule on its own doesn't raise an alert, but you can still see it in `rule_hits`.
- The threshold is stored with the model version, so they can't get mixed up.
- The pipeline picks up the champion when it starts. A triggered run always has the newest one, a continuous run
  has to be restarted.
- Each score records its model version, and older payments keep the score they got.

## What went wrong first

In the first version I just named the features with the largest contributions. Every single flagged payment then
had the reason `YOUNG_MERCHANT`, even though 83% of them went to a person and not to a merchant at all.

The model had learned that established merchants are safe, so *having no merchant
age* pushed the score up. A large contribution only says that a value mattered, not that it was high. Now every
reason has a condition, and the check job tests each one against the payment's features.

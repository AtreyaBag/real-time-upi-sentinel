# Fraud features, rules and model

This is the part of the `lakehouse` pipeline that gives every payment in `silver.payments_enriched` a score.

```mermaid
flowchart LR
  e[(silver.payments_enriched)] --> a[Payee's last hour<br>state per payee]
  a --> b[Payer's last 30 days, and money just received<br>state per account]
  b --> f[(silver.payment_features)]
  f --> r[Six rules] --> s[(silver.payment_scores)]
  f --> m[LightGBM model<br>from Unity Catalog] --> s
```

| Table | One row is |
|---|---|
| `silver.payment_features` | What we knew about a payment at that moment, from earlier payments only |
| `silver.payment_scores` | Its risk score, whether it is flagged, the rules it hit, the reasons and the model version |

```bash
databricks bundle run refresh_lakehouse -t test -p upi-sentinel  # score new payments
databricks bundle run train_model -t test -p upi-sentinel        # check features, train, score
```

Run `refresh_lakehouse` once before the first `train_model`, because training needs the features. There's no
score table until a model exists. Only training reads the labels, the pipeline never does.

## Results

The model trains on days 8 to 18, picks its threshold on the next 5 days and is tested on the last 7. I skip the
first week, because accounts have no history yet. The test days have 84,190 payments, 706 of them fraud:

| | Flagged | Precision | Recall |
|---|---|---|---|
| **Model** | 710 | **89.6%** | **90.1%** |
| The six rules | 909 | 60.5% | 77.9% |
| Baseline: four simple rules | 756 | 52.0% | 55.7% |

| Fraud caught | Model | Six rules | Baseline |
|---|---|---|---|
| `collect_scam` | 94.8% | 100% | 0% |
| `device_swap` | 97.0% | 100% | 49.5% |
| `impossible_travel` | 98.8% | 79.5% | 68.7% |
| `mule_account` | 79.3% | 78.3% | 78.3% |
| `rapid_burst` | 87.4% | 64.3% | 64.3% |

It will never catch all of `rapid_burst` and `mule_account`. The first few payments of a burst look like any other
payment.

### Was it just a lucky month?

I wondered about that too. `uv run tools/new_world.py --repeat` trains and tests the same way on seven simulated
months:

| World and first day | Precision | Recall |
|---|---|---|
| 7, 22 November (the month in dev) | 89.6% | 89.5% |
| 7, 15 November | 80.0% | 94.3% |
| 7, 26 November | 82.8% | 93.7% |
| 7, 1 December | 91.2% | 92.6% |
| 9, 22 November | 87.9% | 94.9% |
| 10, 22 November | 93.8% | 93.6% |
| 11, 22 November | 94.3% | 93.8% |

Recall is about 90% or better every time. Precision isn't that stable, it moves between 80% and 94%. The threshold
is picked for 90% precision on only 5 days, with 440 frauds in dev, and that doesn't always hold for the next 7. I'd
try more days for picking it, but haven't yet.

### A world it has never seen

The test days above still come from the same simulated world, with the same few scam merchants. So `uv run
tools/new_world.py` trains on one world and tests on another. It runs outside Databricks, which is why the first
row is slightly different from the table above.

| | Precision | Recall |
|---|---|---|
| Later days, same world | 89.7% | 89.5% |
| New world | 97.1% | 80.3% |

Four of the patterns hold up. **`collect_scam` doesn't, it drops from 97% to 40%.** The training data has only three
scam merchants, all less than 40 days old, so the model misses scammers who are a bit older. It needs more
examples, or a feature about the merchant's other customers. I left it like this on purpose: if I tuned the model
until the new world looked good, it wouldn't be a new world any more.

## Can the features be trusted?

The classic mistake here is to use something that wasn't known yet when the payment was made. So every window ends
strictly before the payment, two payments at the same moment don't see each other, and whether the payment itself
went through is not a feature.

To check the stream, [`batch_features.py`](../src/upi_sentinel/batch_features.py) calculates the same features a
second time as SQL windows, without sharing any code. All 359,370 payments in dev match. In test, where the data came
in steps, 5 of 10,227 were different, each because a payment arrived late. After a rebuild there were none.

Training reads the table that the stream wrote. So the model learns from exactly the numbers it will see later.

## Rules and reasons

The rules and their limits are in [`fraud_rules.py`](../src/upi_sentinel/fraud_rules.py). The model decides and the
rules explain ([ADR 4](adr/0004-model-decides-rules-explain.md) says why). All 2,938 flagged payments have at least
one reason, and the check job tests that every reason is true for its payment.

## Time from payment to score

Usually **33 seconds**, and 95% of payments have their score within 50. I measured this in one 10-minute run in the
test target, with 1,560 payments at about 150 a minute:

| Seconds | Median | 95% within | 99% within |
|---|---|---|---|
| Payment to file (the simulator writes one every 10 seconds) | 7.4 | 12.4 | 13.8 |
| File to bronze | 5.5 | 7.5 | 7.6 |
| Bronze to saved score | 16.6 | 38.5 | 58.5 |
| **Payment to score** | **32.6** | **50.4** | **75.6** |

The simulator also delivered 19 payments late on purpose. They were scored about 25 seconds after their file arrived.

My first run was much slower, 99 seconds (median). 55 of them went into the two stateful steps, although a batch had
150 payments at most. It turned out that every batch saves every state partition, even the empty ones. With 8
partitions instead of the default those steps take 7 seconds, and the results are identical.

To run it yourself:

```bash
# This also starts the pipeline. Wait until it has caught up
databricks bundle deploy -t test --var continuous=true -p upi-sentinel
databricks bundle run live_latency -t test -p upi-sentinel
# Stop the pipeline in the workspace, because it uses quota while it runs. Then restore the default
databricks bundle deploy -t test -p upi-sentinel
```

## Edge cases

The `edge_cases` job runs these on Databricks, in the test target, and all of its checks pass. The local tests cover
each window and rule just below and just above its limit.

| Case | Result |
|---|---|
| Rows of an account in any order within a batch | Same features |
| History split over several runs | Same features, from remembered state |
| Payment arrives late | Uses everything before it. Payments already scored are not revised |
| Payment arrives over a day late | Scored, but may miss the oldest part of its history |
| Two payments at the same moment | Neither counts the other |
| First payment of an account | History features are empty, and it is still scored |
| Payment without a location | Travel features are empty. The next one uses the last known location |
| Mule passes money on in a later run | Money received earlier is remembered |
| Unknown payer or payee | Scored with empty profile features |
| No new payments | Features and scores identical |
| No model registered yet | Features are built, scores wait for the first training |
| Model registry fails for another reason | The update fails, so scoring never stops unnoticed |
| New model worse than the baseline | Registered, but does not become champion |

## Limits

- It's simulated data. This shows that the system works, not how good it would be on real fraud.
- I haven't measured heavier traffic. Eight state partitions also limit how much can run in parallel, so more load
  needs more of them.
- Normally I start the pipeline when I need it. An update takes about 4 minutes, and most of that is startup.
- A new model only scores new payments. To score old ones again, do a full refresh of `payment_scores` and then of
  `gold.alerts`, see [Alerts and gold](gold.md#limits).
- Load older days first. A payment that is loaded before older ones keeps the features it got, without that history.
  I once loaded one day first and the 30 days before it afterwards, and the model trained on that had only 82%
  precision, because that one day looked so unusual (27 December 2026). If it happens, fully refresh the pipeline
  before training.
- An account that isn't used any more keeps its last payments in the state.
- Don't set `environment_version` for the pipeline. With version 5 it can't import the editable package or load the
  model.

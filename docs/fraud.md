# Features, rules and model

The `lakehouse` pipeline scores every payment in `silver.payments_enriched`.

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
| `silver.payment_features` | What was known about a payment at that moment, from earlier payments only |
| `silver.payment_scores` | Its risk score, whether it is flagged, the rules it hit, the reasons and the model version |

```bash
databricks bundle run refresh_lakehouse -t test -p upi-sentinel  # score new payments
databricks bundle run train_model -t test -p upi-sentinel        # check features, train, score
```

Run `refresh_lakehouse` once before the first `train_model`, because training needs the features. Until
a model exists there is no score table. Labels are read only by training, never by the pipeline.

## Results

The model trains on days 8 to 18, picks its threshold on the next 5 days, and is tested on the last 7.
The first 7 days are left out, because accounts have no history yet. On the 84,190 payments and 706
frauds of the test days:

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

The first payments of a burst or a mule account look normal, so part of those patterns cannot be caught.

### In other months and other worlds

One month could be a lucky one. `uv run tools/new_world.py --repeat` trains and tests again on seven months
of simulated payments, each time in the same way:

| World and first day | Precision | Recall |
|---|---|---|
| 7, 22 November (the month in dev) | 89.6% | 89.5% |
| 7, 15 November | 80.0% | 94.3% |
| 7, 26 November | 82.8% | 93.7% |
| 7, 1 December | 91.2% | 92.6% |
| 9, 22 November | 87.9% | 94.9% |
| 10, 22 November | 93.8% | 93.6% |
| 11, 22 November | 94.3% | 93.8% |

So recall is about 90% or more every time, but precision moves between 80% and 94%. The threshold is chosen
for 90% precision on only 5 days, with 440 frauds in dev, and does not always hold on the next 7. More days
to choose it on should make it steadier, which has not been tried.

### On customers and scammers it has never seen

The test days come from the same simulated world, with the same few scam merchants. `uv run
tools/new_world.py` trains on one world and tests on another. It runs outside Databricks, so its
training figures differ slightly from those above.

| | Precision | Recall |
|---|---|---|
| Later days, same world | 89.7% | 89.5% |
| New world | 97.1% | 80.3% |

Four patterns hold up. **`collect_scam` drops from 97% to 40%**: training has only three scam merchants, all
under 40 days old, so the model misses scammers that are a little older. It needs more examples, or a
feature about the merchant's other customers. This was not tuned away, because the new world would then
no longer be an honest test.

## Why the features can be trusted

- **Nothing from the future.** Every window ends strictly before the payment. Two payments at the same
  moment do not see each other. The payment's own success or failure is not a feature.
- **Calculated twice.** [`batch_features.py`](../src/upi_sentinel/batch_features.py) computes the same
  features as SQL windows, sharing no code with the stream. All 359,370 payments in dev match. When data
  arrived in steps in test, 5 of 10,227 differed, each because a payment arrived late. After a rebuild
  none did.
- **One definition.** Training reads the table that the stream wrote, so the model is trained on exactly
  what it will see.

## Rules and reasons

Rules and their limits are in [`fraud_rules.py`](../src/upi_sentinel/fraud_rules.py). The model decides
and the rules explain, see [ADR 4](adr/0004-model-decides-rules-explain.md). All 2,938 flagged payments
have at least one reason, and the check job tests that every reason is true for its payment.

## Time from payment to score

A typical live payment has its score **33 seconds** after it was made, and 95% within 50 seconds.
Measured in one 10-minute run in the test target, with 1,560 payments at about 150 a minute:

| Seconds | Median | 95% within | 99% within |
|---|---|---|---|
| Payment to file (the simulator writes one every 10 seconds) | 7.4 | 12.4 | 13.8 |
| File to bronze | 5.5 | 7.5 | 7.6 |
| Bronze to saved score | 16.6 | 38.5 | 58.5 |
| **Payment to score** | **32.6** | **50.4** | **75.6** |

Another 19 payments, which the simulator delivers late on purpose, were scored about 25 seconds after
their file arrived.

The first run took 99 seconds (median), of which 55 were in the two stateful steps, although a batch held
at most 150 payments. Each batch saves every state partition, even an empty one. Eight partitions
instead of the default cut those steps to 7 seconds, with identical results.

To repeat it:

```bash
# This also starts the pipeline. Wait until it has caught up
databricks bundle deploy -t test --var continuous=true -p upi-sentinel
databricks bundle run live_latency -t test -p upi-sentinel
# Stop the pipeline in the workspace, because it uses quota while it runs. Then restore the default
databricks bundle deploy -t test -p upi-sentinel
```

## Edge cases

The `edge_cases` job in the test target runs these on Databricks. All of its checks pass. Local tests cover every window and rule
on both sides of its limit.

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

- The data is simulated. The results show that the system works, not how it would perform on real fraud.
- Heavier traffic has not been measured. Eight state partitions also limit how much work runs in
  parallel, so a larger load needs more.
- In normal use the pipeline runs when triggered, and an update takes about 4 minutes, mostly startup.
- A new model scores only new payments. To score old ones again, fully refresh `payment_scores`
  and then `gold.alerts`, see [Alerts and gold](gold.md#limits).
- Payments that are loaded before older ones keep the features they got, without that history. When
  one day was loaded first and the 30 days before it later, the model trained on them had only 82%
  precision, because that day looked unusual (27 December 2026). After loading older data, fully refresh the
  pipeline before training.
- State for the last payments of an inactive account is kept until the account is used again.
- Leave `environment_version` unset for the pipeline. With version 5, the editable package cannot be
  imported and the model cannot be loaded.

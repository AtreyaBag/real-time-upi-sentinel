# Architecture

The diagram is in the [README](../README.md#how-it-works). This page lists what is deployed, follows one
payment through it, and shows where each promise is kept.

## One payment, from start to end

1. **It arrives.** The simulator writes payments as JSON files to a volume, like an export from a payment
   switch. Some come late, twice or broken on purpose.
2. **It is stored as received.** Auto Loader picks up each new file once and writes every line to
   `bronze.payments` as text, so nothing is lost if a field changes.
3. **It is checked.** A payment that breaks a rule goes to `silver.payments_quarantine` with the reasons.
   A repeated one is left out. The others get the profiles of payer and payee as they were at the moment
   of the payment. See [bronze and silver](lakehouse.md).
4. **It meets its history.** Spark state holds the last 30 days of each account. With the payment itself,
   that gives the model 23 features, such as the distance from the last payment or how many people just
   paid the same payee.
5. **It is scored.** A LightGBM model gives the risk, and six rules help to say why. Both run in the
   stream. See [features, rules and model](fraud.md).
6. **It becomes an alert** if the risk is above the threshold: with a severity and facts in plain English,
   written by templates. For the riskiest, a language model writes a short summary from these facts, and
   code refuses it if it says anything else. See [alerts and gold](gold.md).
7. **An analyst decides.** `sync_review` copies alerts to Postgres, with addresses masked. In the
   [review app](review-app.md) the analyst blocks, clears or escalates.
8. **The decision comes back** to the lakehouse as a label. Labels show how good the alerts are. Training
   does not use them yet, because they exist only for alerts ([ADR 6](adr/0006-decisions-in-postgres.md)).

## What is deployed

One [bundle](../databricks.yml) creates all of this in each target. The targets share a workspace, and each
has its own catalog, `upi_sentinel_dev`, `upi_sentinel_test` or `upi_sentinel_prod`.

| Kind | Name in the bundle | What it does |
|---|---|---|
| Pipeline | `lakehouse` | Everything from files to gold totals, as one serverless streaming pipeline |
| Job | `simulate_payments` | Writes payments, profiles and fraud labels to the volume |
| Job | `refresh_lakehouse` | Runs the pipeline, checks the result, writes AI summaries, masks personal data |
| Job | `train_model` | Trains, tests and registers a model. It becomes the champion only if it beats simple rules |
| Job | `sync_review` | Copies decisions to the lakehouse, and new alerts to the review app |
| Job | `review_summaries` | Has a second model judge a sample of the AI summaries |
| Job, only in prod | `promote_model` | Copies the champion from dev, because prod never trains |
| App | `review` | The review app: FastAPI and one page |
| Dashboard | `monitoring` | Health, data quality and cost |
| Postgres database | `review_queue` | Alerts and decisions of the review app, on Lakebase |
| Volume | `landing` | The files that arrive |
| Schemas | `bronze`, `silver`, `gold`, `ops` | As received, clean, for use, and checks with masks |
| Experiment | `fraud_model` | The training runs in MLflow |

Only in `test`: `edge_cases`, `live_latency`, `masking_test`, `masking_as_analyst` and `dashboard_test`. They
write broken data on purpose, or measure.

No job has a schedule. A deploy starts them, or a person, because an idle system uses no quota.

### Tables

| Schema | Written by the pipeline | Written by jobs |
|---|---|---|
| `bronze` | `payments`, `customers`, `merchants` | |
| `silver` | `payments`, `customers`, `merchants`, `payments_quarantine`, `customers_quarantine`, `merchants_quarantine`, `payments_enriched`, `payment_features`, `payment_scores` | `decisions`, `analyst_labels` |
| `gold` | `alerts`, `daily_totals`, `daily_reasons`, `merchant_risk`, `customer_360` | `alert_summaries`, `alert_details`, `review_results`, and the model `fraud_model` |
| `ops` | | `check_results`, `latest_checks`, `feed_quality`, `rejected_rows`, `payment_totals`, `deployment`, and the masks |

On 27 December 2026 this list and the one above were compared with what is really in dev and prod: both
had exactly these tables, jobs, pipelines, apps and dashboards. `tests/test_docs.py` compares them with the
bundle and the code on every push.

## Where each promise is kept

| Promise | Kept by |
|---|---|
| No payment is lost or counted twice | The check job compares every table with the simulator's own counts, after each run |
| Nothing from the future is used | Every window ends before the payment, and a [second calculation](fraud.md#why-the-features-can-be-trusted) must agree |
| No alert without a reason | A rule of the pipeline, and a check that each reason is true |
| No invented summary | [Code checks](gold.md#how-an-answer-is-checked) before an analyst sees it |
| One decision for each version of an alert | [A function in Postgres](adr/0006-decisions-in-postgres.md), which the app cannot get around |
| No personal data for analysts | [Masks by tag](governance.md), and a scan that takes their access away if it finds any |
| No unchecked change in prod | [One workflow](delivery.md), with dev before prod and a person in between |

## What would change with real payments

- **The source.** A payment switch would send events to Kafka or a similar broker instead of files. Only
  the code of `bronze` changes. A sub-second answer would also need Real-Time Mode, see
  [ADR 1](adr/0001-micro-batch-streaming.md).
- **The volume.** One stream with 8 state partitions was enough for 150 payments a minute. More needs
  more partitions, which has not been measured.
- **The labels.** Real fraud is known only weeks later, from complaints. Training would have to wait for
  them, and also need some payments that were not flagged.
- **The accounts.** Dev and prod would be in separate workspaces, and alerts from the monitoring would go to
  whoever is on call.

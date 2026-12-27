# Architecture

The picture is in the [README](../README.md#how-it-works). Here I follow one payment through the system, list
everything that gets deployed, and say what I'd change for real payments.

## One payment, from start to end

1. The simulator writes it to a volume as a line in a JSON file, a bit like an export from a payment switch. Some
   payments come late, some come twice, and some are broken on purpose.
2. Auto Loader picks up each new file once and writes every line to `bronze.payments` as text. If a field changes,
   nothing is lost.
3. Then it gets checked. A payment that breaks a rule goes to `silver.payments_quarantine` together with the
   reasons, and a repeat is left out. The rest get the profiles of payer and payee as they were at that moment. More
   in [bronze and silver](lakehouse.md).
4. Spark state remembers the last 30 days of each account. Together with the payment itself, that makes 23 features
   for the model, like the distance from the last payment or how many people have just paid the same payee.
5. A LightGBM model scores it, and six rules help to explain the score. Both run in the stream, see
   [features, rules and model](fraud.md).
6. If the score is above the threshold, it's an alert, with a severity and its facts in plain English. Those come
   from templates. For the riskiest alerts an LLM turns the facts into a short summary, which my code refuses if it
   says anything that isn't in them. See [alerts and gold](gold.md).
7. `sync_review` copies the alert to Postgres, with masked addresses, and an analyst blocks, clears or escalates it
   in the [review app](review-app.md).
8. The decision goes back to the lakehouse as a label. For now the labels only show how good the alerts are. I
   don't train on them, because they exist for alerts only ([ADR 6](adr/0006-decisions-in-postgres.md)).

## What is deployed

One [bundle](../databricks.yml) creates all of this. The three targets share a workspace, but each has its own
catalog, `upi_sentinel_dev`, `upi_sentinel_test` or `upi_sentinel_prod`.

| Kind | Name in the bundle | What it does |
|---|---|---|
| Pipeline | `lakehouse` | Everything from files to gold totals, as one serverless streaming pipeline |
| Job | `simulate_payments` | Writes payments, profiles and fraud labels to the volume |
| Job | `refresh_lakehouse` | Runs the pipeline, checks the result, writes AI summaries, masks personal data |
| Job | `train_model` | Trains, tests and registers a model, which only becomes the champion if it beats simple rules |
| Job | `sync_review` | Copies decisions to the lakehouse, and new alerts to the review app |
| Job | `review_summaries` | Lets a second model judge a sample of the AI summaries |
| Job, only in prod | `promote_model` | Copies the champion from dev, because prod never trains |
| App | `review` | The review app: FastAPI and one page |
| Dashboard | `monitoring` | Health, data quality and cost |
| Postgres database | `review_queue` | Alerts and decisions of the review app, on Lakebase |
| Volume | `landing` | The files that arrive |
| Schemas | `bronze`, `silver`, `gold`, `ops` | As received, clean, for use, and checks with masks |
| Experiment | `fraud_model` | The training runs in MLflow |

Only in `test`: `edge_cases`, `live_latency`, `masking_test`, `masking_as_analyst` and `dashboard_test`. They
either write broken data on purpose or measure something.

None of the jobs has a schedule. They start with a deploy or when I run them, because a system that sits idle
doesn't use any quota.

### Tables

| Schema | Written by the pipeline | Written by jobs |
|---|---|---|
| `bronze` | `payments`, `customers`, `merchants` | |
| `silver` | `payments`, `customers`, `merchants`, `payments_quarantine`, `customers_quarantine`, `merchants_quarantine`, `payments_enriched`, `payment_features`, `payment_scores` | `decisions`, `analyst_labels` |
| `gold` | `alerts`, `daily_totals`, `daily_reasons`, `merchant_risk`, `customer_360` | `alert_summaries`, `alert_details`, `review_results`, and the model `fraud_model` |
| `ops` | | `check_results`, `latest_checks`, `feed_quality`, `rejected_rows`, `payment_totals`, `deployment`, and the masks |

I compared both lists with what really exists in dev and prod on 27 December 2026, and they matched.
`tests/test_docs.py` compares them with the bundle and the code on every push, so this page can't go stale quietly.

## What makes sure of it

| What should always be true | What makes sure of it |
|---|---|
| No payment is lost or counted twice | After each run the check job compares every table with the simulator's own counts |
| Nothing from the future is used | Every window ends before the payment, and a [second calculation](fraud.md#can-the-features-be-trusted) has to agree |
| No alert without a reason | A rule of the pipeline, and a check that each reason is true |
| No invented summary | [Code checks](gold.md#how-an-answer-is-checked) before an analyst sees it |
| One decision for each version of an alert | [A function in Postgres](adr/0006-decisions-in-postgres.md), which the app can't get around |
| No personal data for analysts | [Masks by tag](governance.md), and a scan that takes away their access if it finds some |
| No unchecked change in prod | [One workflow](delivery.md), dev first, then my approval, then prod |

## What I'd change for real payments

Events would come from Kafka or something similar instead of files. Only the code for `bronze` depends on that. To
answer in under a second it would also need Real-Time Mode, see [ADR 1](adr/0001-micro-batch-streaming.md).

Volume is the open question. One stream with 8 state partitions was enough for 150 payments a minute. More traffic
needs more partitions, and I haven't measured how far that goes.

Labels would be slower too. With real fraud you often only know weeks later, when somebody complains. Training would
have to wait for that, and it would need some payments that were never flagged.

And I'd put dev and prod in separate workspaces, and send failed checks to whoever is on call.

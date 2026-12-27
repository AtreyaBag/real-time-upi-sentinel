# UPI Sentinel

A UPI payment settles in seconds, but a lot of fraud checks still run as a batch job the next day. By then the
money is gone.

UPI Sentinel scores a payment within seconds, says in plain English what looks wrong with it, and puts it in a
queue where an analyst can block or clear it. It runs on Databricks Free Edition, with separate dev and prod.

There's no real payment data in here. I wrote a simulator that plants five kinds of fraud and labels them, so I
can check how much of it the system actually catches.

![Blocking one alert and escalating the next](docs/images/review-app.gif)

## How well does it work?

| | Result | Details |
|---|---|---|
| Model, tested on the 7 days after its training data | 90% of what it flags is fraud, and it catches 90% of all fraud | [Model](docs/fraud.md#results) |
| Same thing, repeated on 7 other months and simulated worlds | 80 to 94%, and 90 to 95% | [Repeats](docs/fraud.md#was-it-just-a-lucky-month) |
| Four simple rules, for comparison | 52%, and 56% | [Model](docs/fraud.md#results) |
| Time from payment to score, live | 33 seconds (median), 95% within 50 | [Latency](docs/fraud.md#time-from-payment-to-score) |
| Payments that get an AI summary | 0.7%, about 1 US dollar for a month of 359,370 payments at list price | [Cost](docs/gold.md#cost) |
| AI summaries that were wrong, in a sample of 100 | None | [Error rate](docs/gold.md#how-often-is-a-summary-wrong) |
| Personal data an analyst can get at | None that my 121 checks could find | [Masking](docs/governance.md#results-on-databricks) |
| Data checks after every deploy | 57, all green in dev and prod | [Delivery](docs/delivery.md#results) |

Free Edition doesn't let you touch most Spark settings, so for the tuning part I ran open-source Spark in Docker
on 100 million payments. The [write-up](docs/tuning.md) has the query plans, and also the things I tried that
didn't help.

| What I changed | Before | After | Details |
|---|---|---|---|
| One merchant has half of all payments: let Spark split it | 76 s | 54 s | [Skew](docs/tuning.md#1-one-merchant-with-half-of-all-payments) |
| Broadcast the small table instead of a sort-merge join | 58 s | 21 s | [Joins](docs/tuning.md#2-which-join) |
| Compact 20,000 small files into 44 | 23 s | 11 s | [Small files](docs/tuning.md#4-small-files) |
| Look up one customer: cluster the table by customer | 11.4 s | 1.2 s | [Data skipping](docs/tuning.md#5-which-files-can-be-skipped) |
| Python UDF rewritten as built-in SQL | 58 s | 24 s | [Functions](docs/tuning.md#6-python-or-built-in-functions) |

A word of caution about these numbers. It's simulated fraud, so they tell you the system works, not how it would
do at a bank. When I tested the model on a world it had never seen, it still caught 80% of the fraud, but one
pattern (collect-request scams) fell [from 97% to 40%](docs/fraud.md#a-world-it-has-never-seen). And the 33 seconds
need the pipeline running all the time. I normally start it only when I need it, to save quota, and then a run
takes [about 4 minutes](docs/fraud.md#limits).

## How it works

```mermaid
flowchart TB
  sim[simulate_payments<br>payments, profiles, fraud labels] --> landing[(bronze.landing<br>files)]
  landing -->|Auto Loader| bronze

  subgraph lakehouse [lakehouse: one streaming pipeline]
    bronze[(bronze.payments<br>as received)] -->|rules, repeats removed,<br>profiles joined| silver[(silver.payments_enriched)]
    bronze -->|broken rows| bad[(silver.payments_quarantine)]
    silver -->|history of payer<br>and payee in state| features[(silver.payment_features)]
    features -->|model and rules| scores[(silver.payment_scores)]
    scores -->|flagged, with facts| alerts[(gold.alerts)]
    alerts --> totals[(gold.daily_totals<br>gold.customer_360<br>gold.merchant_risk)]
    silver --> totals
  end

  landing -->|fraud labels| train
  features --> train[train_model<br>LightGBM, MLflow] --> model[(gold.fraud_model<br>Unity Catalog)] --> scores
  alerts -->|the riskiest| ai[ai_query summary,<br>checked by code] --> details[(gold.alert_details)]
  alerts --> details
  details -->|sync_review,<br>addresses masked| queue[(review_queue<br>Lakebase Postgres)]
  queue <--> app[review<br>the analysts' app]
  queue -->|sync_review,<br>decisions as labels| labels[(silver.analyst_labels)]
  lakehouse --> govern[govern<br>masks and checks] --> results[(ops.check_results)] --> monitoring[monitoring<br>dashboard]
```

Everything in the diagram comes out of this repo. There are three copies, `dev`, `test` and `prod`, each in its own
catalog. When I push to `main`, GitHub Actions runs the tests, deploys to dev, loads a day of payments there and
checks the result. Prod then [waits for me to approve it](docs/delivery.md).

[Architecture](docs/architecture.md) follows one payment through the whole thing and lists every job and table.
These are the decisions that shaped it most. Each link also covers the options I dropped:

| Question | Answer |
|---|---|
| How does a payment know its account's past? | [Recent payments are kept in Spark state](docs/adr/0003-keep-recent-payments-in-state.md) |
| Model or rules? | [The model decides, the rules explain](docs/adr/0004-model-decides-rules-explain.md) |
| What if the LLM is wrong, or down? | [Alerts don't depend on it, and code checks every answer](docs/adr/0005-ai-summaries-beside-the-pipeline.md) |
| What if two analysts pick the same alert? | [Postgres lets only the first one through](docs/adr/0006-decisions-in-postgres.md) |
| What if someone adds a column with personal data? | [A scan finds it and analysts lose access until it's tagged](docs/adr/0007-mask-by-tag.md) |
| Who may deploy to prod? | [Only GitHub, after an approval](docs/adr/0008-deploy-from-github.md) |

This is the data quality page of the monitoring dashboard in dev:

![Data quality page of the dashboard](docs/images/dashboard.png)

## Try it on your laptop

You need [uv](https://docs.astral.sh/uv/getting-started/installation/), Java 17, Postgres 16 or newer and
Chrome. Python comes with uv.

```bash
# macOS
brew install uv openjdk@17 postgresql@17
export JAVA_HOME="$(brew --prefix openjdk@17)" PATH="$(brew --prefix postgresql@17)/bin:$PATH"

# Ubuntu 24.04
curl -LsSf https://astral.sh/uv/install.sh | sh
sudo apt install openjdk-17-jre-headless postgresql
```

```bash
git clone https://github.com/AtreyaBag/real-time-upi-sentinel.git
cd real-time-upi-sentinel
uv sync

uv run tools/local_demo.py                                    # the review app with 8 sample alerts
uv run simulate --output ./out --start 2026-12-01 --days 1    # one day of payments as files

uv run ruff check .
uv run pytest -n auto                                         # takes a few minutes
```

## Run it on Databricks

The [Free Edition](https://www.databricks.com/learn/free-edition) is enough, and it's free. [Setup](docs/setup.md)
takes you from an empty workspace to deploys from GitHub, and the [demo](docs/demo.md) is a tour of the running
system.

## What's where

| Path | Contents |
|---|---|
| `databricks.yml`, `resources/` | The Databricks bundle: targets, jobs, pipeline, storage, app and dashboard |
| `pipelines/` | The Lakeflow pipeline |
| `src/upi_sentinel/` | Most of the logic, as a normal Python package |
| `app/` | The review app: FastAPI and one page |
| `dashboards/` | The monitoring dashboard |
| `benchmarks/` | Spark tuning experiments and their raw results |
| `tests/` | Local tests. The ones in `tests/databricks/` run on Databricks |
| `tools/` | The local demo, and a test of the model on new simulated worlds |
| `probes/` | Quick checks of what the workspace can do |

More to read:

- The big picture: [architecture](docs/architecture.md), [design decisions](docs/adr/) and the
  [checklist](docs/definition-of-done.md) I used to call a part finished
- The data: [simulator](docs/simulator.md), [bronze and silver](docs/lakehouse.md),
  [fraud features and model](docs/fraud.md), [alerts and gold](docs/gold.md)
- Using it: [review app](docs/review-app.md), [who sees what](docs/governance.md), [monitoring](docs/monitoring.md)
- Running it: [setup](docs/setup.md), [demo](docs/demo.md), [delivery](docs/delivery.md),
  [what Free Edition can and can't do](docs/platform-checks.md)
- [Spark tuning](docs/tuning.md)

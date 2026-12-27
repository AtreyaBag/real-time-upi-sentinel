# UPI Sentinel

A real-time fraud lakehouse for UPI payments, deployed on Databricks to dev and prod.

UPI payments settle in seconds, but many fraud checks run as next-day batch jobs. UPI Sentinel scores a
payment seconds after it was made, explains in plain English why it looks like fraud, and gives an
analyst a queue to decide on. All data is synthetic, and every fraud in it is labelled, so the results
can be measured.

![An analyst blocks one alert and passes on another](docs/images/review-app.gif)

## Results

| | Result | Source |
|---|---|---|
| The model, on 7 later days that it never saw | 90% of what it flags is fraud, and it catches 90% of all fraud | [Model](docs/fraud.md#results) |
| The same in 7 trials with other months and worlds | 80 to 94%, and 90 to 95% | [Repeats](docs/fraud.md#in-other-months-and-other-worlds) |
| Four simple rules instead of the model | 52%, and 56% | [Model](docs/fraud.md#results) |
| From payment to score, live | 33 seconds (median), 95% within 50 | [Latency](docs/fraud.md#time-from-payment-to-score) |
| Payments sent to a language model | 0.7%, for about 1 US dollar in a month of 359,370 payments, at list price | [Cost](docs/gold.md#cost) |
| AI summaries read one by one | 100, none of them wrong | [Error rate](docs/gold.md#how-often-a-summary-is-wrong) |
| Personal data that an analyst can see | None, in 121 checks | [Masking](docs/governance.md#results-on-databricks) |
| Checks on the data after every deploy | 57, all passed in dev and prod | [Delivery](docs/delivery.md#results) |

Spark tuning, measured on 100 million payments with open-source Spark. Why each change works, and what did
not help, is in the [tuning report](docs/tuning.md).

| Change | Before | After | Source |
|---|---|---|---|
| Let Spark split a merchant with half of all payments | 76 s | 54 s | [Skew](docs/tuning.md#1-one-merchant-with-half-of-all-payments) |
| Broadcast a small table instead of sorting both | 58 s | 21 s | [Joins](docs/tuning.md#2-which-join) |
| Compact 20,000 small files into 44 | 23 s | 11 s | [Small files](docs/tuning.md#4-small-files) |
| Cluster by customer to find one customer | 11.4 s | 1.2 s | [Data skipping](docs/tuning.md#5-which-files-can-be-skipped) |
| Replace a Python function with built-in SQL | 58 s | 24 s | [Functions](docs/tuning.md#6-python-or-built-in-functions) |

**What these numbers do not show:** how the model would do on real fraud. On a new simulated world it
still catches 80%, but one fraud pattern drops
[from 97% to 40%](docs/fraud.md#on-customers-and-scammers-it-has-never-seen). The 33 seconds were measured
with the pipeline running all the time. To save quota it normally runs only when started, and then takes
[about 4 minutes](docs/fraud.md#limits).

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

Everything in the diagram is deployed from this repository, once for each target: `dev`, `test` and
`prod` each have a catalog of their own. GitHub Actions tests every change, deploys it to dev, loads a
day of payments, checks the result and then [waits for a person](docs/delivery.md) before prod.

[Architecture](docs/architecture.md) lists every job and table, and goes through one payment from start
to end. The main decisions, each with the options that lost:

| Question | Answer |
|---|---|
| How does a payment know its account's past? | [Recent payments are kept in Spark state](docs/adr/0003-keep-recent-payments-in-state.md) |
| Who decides, the model or the rules? | [The model decides, the rules explain](docs/adr/0004-model-decides-rules-explain.md) |
| What if the language model is wrong, or down? | [Every alert is complete without it, and code checks each answer](docs/adr/0005-ai-summaries-beside-the-pipeline.md) |
| What if two analysts decide at once, or the connection breaks? | [Postgres enforces one decision for each version](docs/adr/0006-decisions-in-postgres.md) |
| What if somebody adds a column with personal data? | [A scan finds it, and analysts lose access until it is tagged](docs/adr/0007-mask-by-tag.md) |
| Who may deploy to prod? | [Only GitHub, after an approval](docs/adr/0008-deploy-from-github.md) |

![The data quality page of the monitoring dashboard, in dev](docs/images/dashboard.png)

## Try it on your computer

You need [uv](https://docs.astral.sh/uv/getting-started/installation/), Java 17, Postgres 16 or later,
and Chrome. uv brings Python.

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

uv run tools/local_demo.py                                    # the review app, with 8 example alerts
uv run simulate --output ./out --start 2026-12-01 --days 1    # a day of payments, as files

uv run ruff check .
uv run pytest -n auto                                         # Spark, Postgres and the page in Chrome
```

## Run it on Databricks

It fits in the [Free Edition](https://www.databricks.com/learn/free-edition), which costs nothing.
[Setup](docs/setup.md) goes from an empty workspace to deploys from GitHub. The [demo](docs/demo.md)
then walks through the running system.

## Repository

| Path | Contents |
|---|---|
| `databricks.yml`, `resources/` | The bundle: targets, jobs, the pipeline, storage, the app and the dashboard |
| `pipelines/` | The Lakeflow pipeline |
| `src/upi_sentinel/` | The logic, as a Python package with tests |
| `app/` | The review app: FastAPI and one page |
| `dashboards/` | The monitoring dashboard |
| `benchmarks/` | The Spark tuning experiments and their raw results |
| `tests/` | Local tests, and those that run on Databricks in `tests/databricks/` |
| `tools/` | The local demo, and the test of the model on a new simulated world |
| `probes/` | Small checks of what the workspace supports |

| To read about | See |
|---|---|
| The whole | [Architecture](docs/architecture.md), [decisions](docs/adr/), [definition of done](docs/definition-of-done.md) |
| The data | [Simulator](docs/simulator.md), [bronze and silver](docs/lakehouse.md), [features, rules and model](docs/fraud.md), [alerts and gold](docs/gold.md) |
| Its use | [Review app](docs/review-app.md), [who sees what](docs/governance.md), [monitoring](docs/monitoring.md) |
| Its operation | [Setup](docs/setup.md), [demo](docs/demo.md), [delivery](docs/delivery.md), [platform checks](docs/platform-checks.md) |
| Spark | [Tuning report](docs/tuning.md) |

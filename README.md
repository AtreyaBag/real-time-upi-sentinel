# UPI Sentinel

A real-time UPI fraud and risk lakehouse on Databricks, with a Spark tuning chapter.

UPI payments settle in seconds, but many fraud checks run as next-day batch jobs. UPI Sentinel
aims to flag suspicious payments within a minute, explain each flag in plain English, and give
analysts a queue to review. All data is synthetic, and every fraudulent payment is labelled, so
precision and recall can be measured.

## Results so far

Tested on 7 later days of simulated payments, which the model never saw in training:

| | Precision | Recall |
|---|---|---|
| Model | 90% | 90% |
| Four simple rules | 52% | 56% |

The riskiest 0.7% of payments also get a short AI summary, checked by code against the alert's facts. In
100 of them read one by one, none made a wrong claim. How that was reached, and what still slips through:
[alerts and gold](docs/gold.md).

A live payment is scored 33 seconds after it was made (median). Details, including where the model
fails: [features, rules and model](docs/fraud.md).

Analysts block, clear or escalate alerts in a [review app](docs/review-app.md) on Postgres. Two people
cannot overwrite each other, and a lost connection cannot store a decision twice.

![The review app](docs/images/review-app.png)

Spark tuning, measured on 100 million payments:

| Change | Before | After |
|---|---|---|
| Let Spark split a merchant with half of all payments | 76 s | 54 s |
| Broadcast a small table instead of sorting both | 58 s | 21 s |
| Compact 20,000 small files into 44 | 23 s | 11 s |
| Cluster by customer to find one customer | 11.4 s | 1.2 s |
| Replace a Python function with built-in SQL | 58 s | 24 s |

Why each one works, and what did not help: [Spark tuning](docs/tuning.md).

## Status

| Phase | Scope | State |
|---|---|---|
| 0 | Repo, bundle, CI, Databricks Free Edition checks | Done |
| 1 | Payment simulator with labelled fraud patterns | Done |
| 2 | Bronze and silver tables, data-quality rules, SCD2 | Done |
| 3 | Streaming features, rules, ML scoring with MLflow | Done |
| 4 | `ai_query` alert summaries and gold tables | Done |
| 5 | Lakebase and the analyst review app | Done |
| 6 | Data masking, CI/CD deploys, monitoring dashboard | Done |
| 7 | Spark tuning benchmarks on open-source Spark | Not started |
| 8 | Architecture diagram, performance report, demo | Not started |

## Planned data flow

```mermaid
flowchart LR
  sim[Payment simulator] --> vol[(Landing volume)]
  vol -->|Auto Loader| bronze[(Bronze)]
  bronze -->|Quality rules, dedupe, SCD2| silver[(Silver)]
  bronze -->|Bad rows| q[(Quarantine)]
  silver --> feat[Streaming features] --> score[Rules and ML model]
  score --> gold[(Gold alerts and totals)]
  gold -->|High risk only| ai[ai_query summary, checked by code] --> gold
  gold --> lb[(Lakebase)] --> app[Analyst review app]
  app -->|Decisions become labels| silver
```

## Repository layout

| Path | Contents |
|---|---|
| `databricks.yml` | Declarative Automation Bundle with `dev`, `test` and `prod` targets |
| `resources/` | Schemas, volumes, jobs, the pipeline and the dashboard |
| `pipelines/` | Lakeflow declarative pipeline source |
| `app/` | The analyst review app: FastAPI and one page |
| `src/upi_sentinel/` | Python package with the unit-tested logic |
| `probes/` | Small checks of what the workspace supports |
| `dashboards/` | The monitoring dashboard |
| `tools/` | Test of the model on a new simulated world |
| `tests/` | Local tests, and edge cases that run on Databricks in `tests/databricks/` |
| `docs/` | [Setup](docs/setup.md), [definition of done](docs/definition-of-done.md), [simulator](docs/simulator.md), [bronze and silver](docs/lakehouse.md), [features, rules and model](docs/fraud.md), [alerts and gold](docs/gold.md), [review app](docs/review-app.md), [who sees what](docs/governance.md), [delivery](docs/delivery.md), [monitoring](docs/monitoring.md), [platform checks](docs/platform-checks.md), [decisions](docs/adr/) |

## Run the checks locally

```bash
uv sync
uv run ruff check .
uv run pytest -n auto   # needs Java 17, Postgres 16 and Chrome
```

To deploy to a workspace, follow [docs/setup.md](docs/setup.md).

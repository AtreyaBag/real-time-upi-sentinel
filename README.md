# UPI Sentinel

A real-time UPI fraud and risk lakehouse on Databricks, with a Spark tuning chapter.

UPI payments settle in seconds, but many fraud checks run as next-day batch jobs. UPI Sentinel
aims to flag suspicious payments within seconds, explain each flag in plain English, and give
analysts a queue to review. All data is synthetic, and every fraudulent payment is labelled, so
precision and recall can be measured.

## Status

| Phase | Scope | State |
|---|---|---|
| 0 | Repo, bundle, CI, Databricks Free Edition checks | Done |
| 1 | Payment simulator with labelled fraud patterns | Done |
| 2 | Bronze and silver tables, data-quality rules, SCD2 | Done |
| 3 | Streaming features, rules, ML scoring with MLflow | Not started |
| 4 | `ai_query` alert summaries and gold tables | Not started |
| 5 | Lakebase and the analyst review app | Not started |
| 6 | Data masking, CI/CD deploys, monitoring dashboard | Not started |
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
  score --> gold[(Gold alerts)]
  score -->|High risk only| ai[ai_query summary] --> gold
  gold --> lb[(Lakebase)] --> app[Analyst review app]
  app -->|Decisions become labels| silver
```

## Repository layout

| Path | Contents |
|---|---|
| `databricks.yml` | Declarative Automation Bundle with `dev`, `test` and `prod` targets |
| `resources/` | Schemas, volumes, jobs and the pipeline |
| `pipelines/` | Lakeflow declarative pipeline source |
| `src/upi_sentinel/` | Python package with the unit-tested logic |
| `probes/` | Small checks of what the workspace supports |
| `tests/` | Local tests, and edge cases that run on Databricks in `tests/databricks/` |
| `docs/` | [Setup](docs/setup.md), [definition of done](docs/definition-of-done.md), [simulator](docs/simulator.md), [bronze and silver](docs/lakehouse.md), [platform checks](docs/platform-checks.md), [decisions](docs/adr/) |

## Run the checks locally

```bash
uv sync
uv run ruff check .
uv run pytest   # needs Java 17 or later
```

To deploy to a workspace, follow [docs/setup.md](docs/setup.md).

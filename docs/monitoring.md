# Monitoring

One dashboard for each target, deployed with everything else from
[`monitoring.lvdash.json`](../dashboards/monitoring.lvdash.json).

| Page | Answers | Source |
|---|---|---|
| Health | Is new data arriving? Which runs failed, and how long do they take? Which checks fail now? | `system.lakeflow`, `ops.latest_checks` |
| Data quality | What was received, stored, rejected and left out as a repeat, and why? | `ops` views on bronze and silver |
| Cost | What does it use each day, and what would that cost? | `system.billing` |

Every check in the project (silver, fraud, gold, masks and the dashboard's own figures) stores its result
in `ops.check_results`, so a failed check can be seen without opening a log.

## Are the numbers right?

- After every refresh, `govern` counts received, rejected and repeated payments again from the tables,
  in another way, and fails if the views show something else.
- The `dashboard_test` job runs the dashboard's own queries and compares 14 figures with the tables,
  including DBUs, list price, runs and failed runs. All 14 matched on 26 December 2026.

The first comparison found two mistakes. A run that was tried again has two results in the timeline, and
its minutes overlap. It is now shown once, with its last result, from start to end.

## Limits

- **Free Edition is never billed.** The dashboard shows what the same usage would cost at list price, for
  the whole workspace, because the quota is shared.
- Only an account admin may read cost and runs, and nobody can pass that right on in Free Edition. The
  dashboard therefore uses the rights of whoever looks. Others see only the data quality figures.
- Databricks fills its cost and run tables some hours late (4 hours when measured). Checks and data
  quality are up to date after each refresh.
- Nothing sends an alert. A failed job shows up on the dashboard and in the jobs list.

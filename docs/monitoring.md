# Monitoring

Each target has a dashboard. It's deployed with everything else, from
[`monitoring.lvdash.json`](../dashboards/monitoring.lvdash.json).

| Page | Answers | Source |
|---|---|---|
| Health | Is new data arriving? Which runs failed, and how long do they take? Which checks fail now? | `system.lakeflow`, `ops.latest_checks` |
| Data quality | What was received, stored, rejected and left out as a repeat, and why? | `ops` views on bronze and silver |
| Cost | What does it use each day, and what would that cost? | `system.billing` |

Every check in the project stores its result in `ops.check_results`, whether it's about silver, fraud, gold, masks,
the review queue or the dashboard's own numbers. So I can see a failed check without opening a log.

## Checking the numbers

- After every refresh, `govern` counts received, rejected and repeated payments a second time, in a different way,
  and fails if the views show something else.
- `dashboard_test` runs the dashboard's own queries and compares 14 numbers with the tables, including DBUs, list
  price, runs and failed runs. All 14 matched in test, dev and prod on 26 December 2026.

The first time I compared them, two were wrong. A run that was tried again has two results in the timeline, and its
minutes overlap. Now it's shown once, with its last result, from start to end.

## Trying it with a real failure

I made a check fail in dev on purpose, with a table of unmasked personal data ([delivery](delivery.md#results)). The
dashboard's queries returned the failed check with its one problem, and the `refresh-lakehouse` run as failed after
8.1 minutes.

That turned up another mistake. I had shown the latest result of each check, so when the bad table was gone, its check
stayed red forever. Now only the checks from each suite's last run count.

Looking at the real page changed a few more things. The rejected rows were so few that you couldn't see them next to
all rows, so they got their own chart. The cost chart now says what the money goes to. And the check for the review
queue was missing.

## Limits

- Free Edition is never billed. The dashboard shows what the same usage would cost at list price, and always for the
  whole workspace, because the quota is shared.
- Only an account admin can read cost and runs, and in Free Edition that right can't be passed on. So the dashboard
  uses the rights of whoever is looking, and other people only see the data quality page's numbers.
- Databricks fills its cost and run tables a few hours late. It was 4 hours when I measured it. Checks and data
  quality are up to date after each refresh.
- Nothing sends me a message. A failed job only shows up on the dashboard and in the jobs list.
- Right after a deploy the run counts in `dashboard_test` can be different, if a run reaches the system tables
  between the two counts. Running it again shows whether that was the reason.
- All times are in UTC.

# Platform checks

Early on I checked whether Databricks Free Edition can do what this project needs. This was on 22 December
2026, with Databricks CLI v1.32.0.

| Feature | Result | How I checked |
|---|---|---|
| `ai_query` | Works with `databricks-meta-llama-3-3-70b-instruct`, 6 seconds for one short answer | `probes/ai_query.sql` |
| `ai_query` on many rows | 200 answers in 17 seconds, no quota error | Trial in dev, 23 December 2026 |
| Lakebase | Works. Postgres 17.12, fixed at 1 CU, 512 MB per branch | Created project `upi-sentinel`, ran `SELECT version()` |
| Separate catalogs for dev and prod | Works | `CREATE CATALOG`, see [setup](setup.md) |
| Bundle | `dev` and `prod` validate with `--strict`; `dev` deploys | `databricks bundle validate`, `databricks bundle deploy` |
| Real-Time Mode | Not usable with this design, see [ADR 1](adr/0001-micro-batch-streaming.md) | Only read the Databricks docs, didn't run it |

## When `ai_query` goes wrong

- With `failOnError => false` the answer is in a field called `result`. In my workspace there's no `response`.
- You only get an error message if the call itself fails. A cut-off answer came back without one, and so did a `NULL`
  prompt. An empty prompt gave no error either, the model simply invented an alert.
- An unknown model name fails the whole query, even with `failOnError => false`.
- Even with temperature 0 the text isn't the same every time.

## Limits I had to work around

- Lakebase only goes to sleep after 24 idle hours, and Free Edition doesn't allow a shorter timeout. So one
  connection costs 5.5 DBU, 0.23 an hour for the 24 hours that the database stayed awake (22 December 2026). Asleep
  it uses nothing. You can switch it off by hand, see [the review app](review-app.md#quota).
- About 9 hours after it fell asleep, the database was switched off, and I hadn't done that. A sleeping database
  wakes up when somebody connects. One that is switched off refuses connections until you enable it.
- Serverless environment 5 comes with Python SDK 0.67.0, which can't reach Lakebase. The job installs 0.180.0.
- I used 139 DBU in one day (23 December 2026) without hitting a daily limit. There may still be one.
- Free Edition allows one Lakebase project per account, one 2X-Small SQL warehouse and five job tasks at a time
  ([documentation](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)).
- On 26 December 2026 I ran into these. I'm a workspace admin, but not an account admin of the metastore:
  - Groups for masks must be account groups. `is_member` and `is_account_group_member` answer for different kinds of
    groups.
  - GitHub cannot sign in without a secret, because federation policies are account-level.
  - The right to read cost and runs (`system.billing`, `system.lakeflow`) cannot be passed on, not even to a service
    principal.
  - The owner of a pipeline cannot be changed, but its `run_as` can. All its tables, internal ones included, then
    change their owner by themselves.
  - Views and models can be given only to a group that one is a member of.

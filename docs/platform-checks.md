# Platform checks

What Databricks Free Edition supports, for the features this project depends on. Checked on
22 December 2026 with Databricks CLI v1.32.0.

| Feature | Result | How it was checked |
|---|---|---|
| `ai_query` | Works with `databricks-meta-llama-3-3-70b-instruct`, 6 seconds for one short answer | `probes/ai_query.sql` |
| `ai_query` on many rows | 200 answers in 17 seconds, no quota error | Trial in dev, 23 December 2026 |
| Lakebase | Works. Postgres 17.12, fixed at 1 CU, 512 MB per branch | Created project `upi-sentinel`, ran `SELECT version()` |
| Separate dev and prod catalogs | Works | `CREATE CATALOG`, see [setup](setup.md) |
| Bundle | `dev` and `prod` validate with `--strict`; `dev` deploys | `databricks bundle validate`, `databricks bundle deploy` |
| Real-Time Mode | Not usable with this design, see [ADR 1](adr/0001-micro-batch-streaming.md) | Databricks documentation, not run |

## What `ai_query` does when it goes wrong

- With `failOnError => false` the answer is in the field `result`. Our workspace has no `response` field.
- An error message is set only when the call fails. A cut-off answer, a `NULL` prompt and an empty
  prompt, for which the model invented an alert, all came back without one.
- An unknown model name fails the whole query, even with `failOnError => false`.
- Temperature 0 does not give the same text every time.

## Limits to design around

- Lakebase suspends only after 24 idle hours, and this workspace tier does not allow a shorter
  timeout. How the idle time counts against the Free Edition quota is still to be checked, before
  phase 5.
- Free Edition allows one Lakebase project per account, one 2X-Small SQL warehouse and five job
  tasks at a time
  ([documentation](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)).

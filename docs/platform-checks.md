# Platform checks

What Databricks Free Edition supports, for the features this project depends on.

| Feature | Result | How it was checked |
|---|---|---|
| `ai_query` | Not run yet | `probes/ai_query.sql` |
| Lakebase | Not run yet. Documented limit: one project per account | `databricks postgres list-projects` |
| Separate dev and prod catalogs | Not run yet | `CREATE CATALOG`, see [setup](setup.md) |
| Real-Time Mode | Not usable with this design, see [ADR 1](adr/0001-micro-batch-streaming.md) | Databricks documentation |

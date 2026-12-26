# Bronze and silver

One Lakeflow pipeline loads the simulator's files. The `refresh_lakehouse` job runs it and then checks
that no row was lost.

```bash
databricks bundle run refresh_lakehouse -t test -p upi-sentinel
```

```mermaid
flowchart LR
  files[(Landing files)] -->|Auto Loader| bronze[(bronze.*)]
  bronze --> checked{Type and check}
  checked -->|fails a rule| q[(silver.*_quarantine)]
  checked -->|payments| dedupe[Remove repeats] --> p[(silver.payments)]
  checked -->|customers, merchants| scd[AUTO CDC, SCD type 2] --> h[(silver.customers<br>silver.merchants)]
  p --> join[Join as of payment time]
  h --> join --> e[(silver.payments_enriched)]
```

| Table | One row is |
|---|---|
| `bronze.payments`, `customers`, `merchants` | A line as it arrived, as text, with arrival time and source file |
| `silver.payments` | A valid payment, once for each `txn_id` |
| `silver.payments_enriched` | The same payment with payer and payee details valid at that moment |
| `silver.customers`, `silver.merchants` | A version of a profile, valid from `__START_AT` to `__END_AT` |
| `silver.*_quarantine` | A line that failed, with every rule it broke and the full text received |

Rules are in [`rules.py`](../src/upi_sentinel/rules.py). A missing value fails its rule. Failure counts
for each rule are also in the pipeline's event log.

## Results for 30 days in dev

| | Rows |
|---|---|
| Payment lines received | 361,862 |
| Clean payments in silver | 359,370 |
| Quarantined | 731 |
| Repeats removed | 1,761 |
| Customers, with history | 5,000 customers, 5,305 versions |

Every number equals the simulator's manifest. A refresh takes about 3 minutes, and the checks about 3
more, on Free Edition serverless compute.

## Edge cases

`databricks bundle run edge_cases -t test` runs these on Databricks, in the separate
`upi_sentinel_test` catalog. It takes about 45 minutes and makes 153 checks,
including those for [fraud](fraud.md#edge-cases) and [gold](gold.md#edge-cases). Local tests cover every rule and its limits.

| Case | Result |
|---|---|
| Same payment twice in a file, in a later file, or in an overlapping run | Kept once |
| Same payment again after 400 days (local test) | Kept once, see [ADR 2](adr/0002-exact-deduplication.md) |
| Late payment, or a month loaded after newer data | Kept |
| Broken copy first, good copy later | Good copy kept, broken copy quarantined |
| Cut-off JSON, wrong type, renamed field | Quarantined with the original text |
| Blank line, empty file | Ignored |
| New field in the source | Added to bronze, pipeline continues |
| Version 3 of a profile before version 2, repeated snapshot | History correct |
| Payment at the exact moment a profile changes | Gets the new version |
| Payer or payee unknown | Payment kept, profile columns empty |
| Refresh with no new files | All silver tables identical |
| Full rebuild | All silver tables identical, except as described below |

## Limits

- If a profile change arrives after a payment was processed, that payment keeps the older details
  until the next full rebuild.
- If one UPI address belonged to two customers at the same time, their payments would be duplicated
  in `payments_enriched`. The check job fails if this happens.
- On a repeat run, `edge_cases` skips simulated files it has already loaded. To compare step-by-step
  loading with a rebuild on all of them, start from an empty test catalog.
- Profile deletion is not handled, because the feed has no deletes.

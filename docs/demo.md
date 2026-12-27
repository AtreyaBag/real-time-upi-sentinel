# Demo

Fifteen minutes from a payment to an analyst's decision, and back. It runs in the `test` target, where
nothing can go wrong for dev or prod. [Setup](setup.md) must be done, up to step 5.

No workspace at hand? `uv run tools/local_demo.py` shows the review app on any computer, see the
[README](../README.md#try-it-on-your-computer).

## Half an hour before

```bash
export DATABRICKS_CONFIG_PROFILE=upi-sentinel
databricks bundle run sync_review -t test   # switches the database on, and fills the app
databricks bundle run review -t test        # starts the app, about 4 minutes, and prints its address
```

Open these tabs: the app, twice in two windows, the pipeline `upi-sentinel-lakehouse-test`, the dashboard
"UPI Sentinel monitoring (test)", the SQL editor, and the Actions page of the repository on GitHub.

## The walk

### 1. The problem

UPI payments are final within seconds, and many fraud checks run the next day. Show the
[diagram](../README.md#how-it-works): files arrive on top, an analyst decides at the bottom, and everything
in between is one streaming pipeline and a few jobs.

### 2. Payments arrive

Choose a day that has not been loaded yet.

```bash
databricks bundle run simulate_payments -t test --params start=2026-12-24,days=1
databricks bundle run refresh_lakehouse -t test
```

About 12,000 payments, with fraud hidden in them. The second job takes some minutes. Meanwhile show the
pipeline's graph, and what was broken in the payments:

```sql
SELECT txn_id, failed_rules, received
FROM upi_sentinel_test.silver.payments_quarantine
ORDER BY _ingested_at DESC LIMIT 5;
```

Nothing is thrown away. The reasons stand beside the line as it was received.

### 3. Why a payment looks like fraud

```sql
SELECT a.txn_id, a.risk_score, a.rule_hits, a.reason_codes,
       f.km_from_last, f.speed_kmh, f.sent_5m, f.payee_payers_60m, f.device_age_minutes
FROM upi_sentinel_test.gold.alerts a
JOIN upi_sentinel_test.silver.payment_features f USING (txn_id)
ORDER BY a.scored_at DESC, a.risk_score DESC LIMIT 10;
```

Each feature uses only what was known before the payment. The model decides, and the rules help to say why.

### 4. What the language model may say

```sql
SELECT facts, description, description_by
FROM upi_sentinel_test.gold.alert_details
WHERE description_by = 'AI'
ORDER BY scored_at DESC LIMIT 5;
```

Templates write the facts. The model only shortens them. These are answers that the code refused:

```sql
SELECT problems, summary
FROM upi_sentinel_test.gold.alert_summaries
WHERE status = 'REJECTED' LIMIT 5;
```

### 5. An analyst decides

In the app, open the first alert and read the facts. Then open the same alert in the second window. Block
it in the first, and try to clear it in the second: nothing is stored, and the page says who was faster.
Escalate another one without a note, and the app asks for one.

### 6. The decision comes back

```bash
databricks bundle run sync_review -t test
```

```sql
SELECT * FROM upi_sentinel_test.silver.analyst_labels ORDER BY decided_at DESC LIMIT 5;
```

### 7. Who sees what

```sql
SELECT * FROM upi_sentinel_test.silver.customers LIMIT 5;
```

You see real values, because you are in `upi_pii_readers`. In the catalog, the columns carry the tag
`upi_pii`, and the catalog has one mask policy for each kind of data. The app showed `ra***@okbank`. What an
analyst gets from the same query was compared for every column, see [who sees what](governance.md).

### 8. Is it healthy, and what does it cost?

Open the dashboard: failed checks come first, then rejected rows and their reasons, then the cost of each
day by product.

### 9. How a change gets to prod

Open the last run of the Deploy workflow: tests, dev, a person's approval, prod. Then the
[run that was stopped](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51912348836),
because somebody had left personal data unmasked in dev.

### 10. Making Spark faster

Show the [tuning report](tuning.md): one merchant with half of all payments, and what the slowest task did
before and after.

## Afterwards

A running app and an awake database use about 0.73 DBU an hour, see [quota](review-app.md#quota).

```bash
databricks apps stop upi-sentinel-review-test
databricks postgres update-endpoint \
  projects/upi-sentinel/branches/production/endpoints/primary spec.disabled \
  --json '{"spec": {"disabled": true}}'
```

# Demo

From a payment to an analyst's decision and back, in about fifteen minutes. It runs in the `test` target,
where nothing can go wrong for dev or prod. [Setup](setup.md) must be done, up to step 5.

No workspace at hand? `uv run tools/local_demo.py` shows the review app on any computer, see the
[README](../README.md#try-it-on-your-computer).

## Half an hour before

Load a day of payments that is not there yet, for example yesterday. This query lists the days that
are. Days with only a few payments come from the edge-case tests.

```sql
SELECT date(event_ts) AS day, count(*) AS payments
FROM upi_sentinel_test.silver.payments GROUP BY 1 ORDER BY 1;
```

```bash
export DATABRICKS_CONFIG_PROFILE=upi-sentinel
export BUNDLE_VAR_postgres_role=projects/upi-sentinel/branches/production/roles/<your role>

databricks bundle deploy -t test
databricks bundle run simulate_payments -t test --params start=2026-12-25,days=1   # 3 minutes
databricks bundle run refresh_lakehouse -t test                                    # 10 minutes
databricks bundle run sync_review -t test   # 4 minutes. Also switches the database on
databricks bundle run review -t test        # 3 minutes. Starts the app and prints its address
```

If the test target uses a model of its own, set `BUNDLE_VAR_model` too, as in [setup](setup.md#5-try-it-in-the-test-target).

Open these tabs: the app in two windows side by side, the pipeline `upi-sentinel-lakehouse-test`, the
dashboard "UPI Sentinel monitoring (dev)", the SQL editor, and the Actions page of the repository on GitHub.
The app and the query in step 9 show your email address, so mind that in a recording.

## The walk

### 1. The problem

UPI payments are final within seconds, and many fraud checks run the next day. Show the
[diagram](../README.md#how-it-works): files arrive on top, an analyst decides at the bottom, and everything
in between is one streaming pipeline and a few jobs.

### 2. Payments arrive

Show the pipeline's graph with the last update: about 12,000 payments, with fraud hidden in them, and some
broken on purpose.

```sql
SELECT txn_id, failed_rules, received
FROM upi_sentinel_test.silver.payments_quarantine
ORDER BY _ingested_at DESC LIMIT 5;
```

Nothing is thrown away. The reasons stand beside the line as it was received, such as a payment on
31 February.

### 3. Why a payment looks like fraud

The riskiest alert for each combination of rules:

```sql
SELECT a.txn_id, round(a.risk_score, 3) AS risk_score, a.rule_hits, a.reason_codes,
       round(f.km_from_last) AS km_from_last, round(f.speed_kmh) AS speed_kmh,
       f.sent_5m, f.payee_payers_60m, round(f.device_age_minutes) AS device_age_minutes
FROM upi_sentinel_test.gold.alerts a
JOIN upi_sentinel_test.silver.payment_features f USING (txn_id)
QUALIFY row_number() OVER (PARTITION BY a.rule_hits ORDER BY a.risk_score DESC) = 1
ORDER BY a.risk_score DESC;
```

Each feature uses only what was known before the payment. The model decides, and the rules help to say why.
Where `rule_hits` is empty, only the model noticed.

### 4. What the language model may say

```sql
SELECT facts, description
FROM upi_sentinel_test.gold.alert_details
WHERE description_by = 'AI'
ORDER BY scored_at DESC LIMIT 5;
```

Templates write the facts. The model only shortens them. These are answers that the code refused, and why:

```sql
SELECT problems, answer:summary AS refused_text
FROM upi_sentinel_test.gold.alert_summaries
WHERE status = 'REJECTED' ORDER BY created_at DESC LIMIT 5;
```

### 5. An analyst decides

Open the first alert in both windows and read the facts. Block it in the first window, then try to clear it in
the second: nothing is stored, and the page shows the decision that was faster. Try to escalate the next alert
without a note, and the app asks for one.

Now start the way back, which takes 3 minutes, and go on with the next steps meanwhile:

```bash
databricks bundle run sync_review -t test
```

### 6. Who sees what

```sql
SELECT * FROM upi_sentinel_test.silver.customers LIMIT 5;
```

You see real values, because you are in `upi_pii_readers`. In the catalog, the columns carry the tag
`upi_pii`, and the catalog has one mask policy for each kind of data. The app showed only `ra***@simbank`.
What an analyst gets from the same query was compared for every column, see [who sees what](governance.md).

### 7. Is it healthy, and what does it cost?

Open the dashboard: failed checks come first, then rejected rows and their reasons, then the cost of each
day by product.

### 8. How a change gets to prod

Open the last run of the Deploy workflow: tests, dev, a person's approval, prod. Then the
[run that was stopped](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51912348836),
because a table with unmasked personal data had been put into dev, to see what happens.

### 9. The decision comes back

```sql
SELECT * FROM upi_sentinel_test.silver.analyst_labels ORDER BY decided_at DESC LIMIT 5;
```

The blocked alert is now a label. The escalated one is not, because nobody has settled it yet.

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

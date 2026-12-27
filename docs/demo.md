# Demo

This walk goes from a payment to an analyst's decision and back, in about fifteen minutes. It runs in the `test`
target, so nothing can go wrong for dev or prod. You need the [setup](setup.md) up to step 5.

If you don't have a workspace, `uv run tools/local_demo.py` shows the review app on any laptop, see the
[README](../README.md#try-it-on-your-laptop).

## Half an hour before

Load a day of payments that isn't there yet, yesterday for example. This lists the days you already have. The ones
with only a few payments come from the edge-case tests.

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

If your test target uses its own model, set `BUNDLE_VAR_model` too, as in
[setup](setup.md#5-try-it-in-the-test-target).

Open these tabs: the app in two windows side by side, the pipeline `upi-sentinel-lakehouse-test`, the
dashboard "UPI Sentinel monitoring (dev)", the SQL editor, and the Actions page of the repository on GitHub.
If you record this, keep in mind that the app and the query in step 9 show your email address.

## The walk

### 1. The problem

A UPI payment is final within seconds, but many fraud checks run the next day. Show the
[diagram](../README.md#how-it-works). Files arrive at the top, an analyst decides at the bottom, and in between
there's one streaming pipeline and a few jobs.

### 2. Payments arrive

Show the pipeline's graph with the last update. That's about 12,000 payments, with some fraud hidden in them and a few
that are broken on purpose.

```sql
SELECT txn_id, failed_rules, received
FROM upi_sentinel_test.silver.payments_quarantine
ORDER BY _ingested_at DESC LIMIT 5;
```

Nothing gets thrown away. You see the line as it came in, and next to it why it was rejected. One kind of broken
payment happened on 31 February.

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

Every feature uses only what was known before the payment. The model decides, and the rules help to explain it. If
`rule_hits` is empty, only the model noticed.

### 4. What the AI may say

```sql
SELECT facts, description
FROM upi_sentinel_test.gold.alert_details
WHERE description_by = 'AI'
ORDER BY scored_at DESC LIMIT 5;
```

The facts come from templates, and the LLM only shortens them. These are answers that my code refused, and why:

```sql
SELECT problems, answer:summary AS refused_text
FROM upi_sentinel_test.gold.alert_summaries
WHERE status = 'REJECTED' ORDER BY created_at DESC LIMIT 5;
```

### 5. An analyst decides

Open the first alert in both windows and read the facts. Block it in the first window, then try to clear it in the
second. Nothing is stored, and the page shows who was faster. Then try to escalate the next alert without a note. The
app asks for one.

Now send the decisions back. It takes 3 minutes, so go on with the next steps while it runs:

```bash
databricks bundle run sync_review -t test
```

### 6. Who sees what

```sql
SELECT * FROM upi_sentinel_test.silver.customers LIMIT 5;
```

You see real values, because you're in `upi_pii_readers`. The app only showed `ra***@simbank`. In the catalog, show
the `upi_pii` tag on the columns and the mask policies, one for each kind of data. What an analyst gets from the
same query is tested for every column, see [who sees what](governance.md).

### 7. Is it healthy, and what does it cost?

Open the dashboard and go through its pages: failed checks, then rejected rows and their reasons, then the cost of
each day by product.

### 8. How a change gets to prod

Open the last run of the Deploy workflow, with tests, dev, the approval and prod. Then show [one that was
stopped](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51912348836). For that one I put a table
with unmasked personal data into dev, just to see what happens.

### 9. The decision comes back

```sql
SELECT * FROM upi_sentinel_test.silver.analyst_labels ORDER BY decided_at DESC LIMIT 5;
```

The blocked alert is a label now. The escalated one isn't, because nobody has settled it yet.

### 10. Making Spark faster

Finish with the [tuning report](tuning.md), where one merchant has half of all payments. The two charts show the
slowest task before and after the fix.

## Afterwards

Don't forget to switch things off. The app and the database use about 0.73 DBU an hour, see
[quota](review-app.md#quota).

```bash
databricks apps stop upi-sentinel-review-test
databricks postgres update-endpoint \
  projects/upi-sentinel/branches/production/endpoints/primary spec.disabled \
  --json '{"spec": {"disabled": true}}'
```

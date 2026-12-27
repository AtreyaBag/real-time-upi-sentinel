# The review app

This is where an analyst works. The app shows the alerts, riskiest first, and they block, clear or escalate each one.
Their decisions go back to the lakehouse as labels.

```mermaid
flowchart LR
  v[gold.alert_details] -->|sync_review job, addresses masked| q[(Lakebase: review.alerts)]
  q --> app[Review app]
  app -->|review.decide| d[(Lakebase: review.decisions)]
  d -->|sync_review job| s[(silver.decisions)]
  s --> l[silver.analyst_labels]
  l --> r[gold.review_results]
```

| Where | Name | One row is |
|---|---|---|
| Lakebase | `review.alerts` | An alert as the analyst sees it, with its status and version |
| Lakebase | `review.decisions` | One decision: who, when, what and why. Never changed or deleted |
| Lakehouse | `silver.decisions` | A copy of each decision |
| Lakehouse | `silver.analyst_labels` | The latest verdict on a payment: fraud or not (a view) |
| Lakehouse | `gold.review_results` | Alerts, reviews and confirmed fraud by severity and pattern (a view) |

## Run it

```bash
databricks bundle run sync_review -t test -p upi-sentinel   # alerts in, decisions out
databricks bundle run review -t test -p upi-sentinel        # start the app and print its address
databricks apps stop upi-sentinel-review-test -p upi-sentinel
```

The easiest way to try it on a laptop is `uv run tools/local_demo.py`. With your own Postgres, and the tables
created by `review_queue.set_up`, it's this:

```bash
cd app && LOCAL_ANALYST=me@example.com PGHOST=localhost PGDATABASE=review uv run uvicorn app:app
```

## Rules

- Open and escalated alerts can be blocked or cleared without a note. Escalating needs one.
- Changing a blocked or cleared alert needs a note. The earlier decision stays in the history.
- A decision is for the version of the alert that the analyst saw. If somebody else was faster, nothing is stored. The
  page shows what they decided and keeps the note.
- An escalated alert has no label until somebody settles it.

The database enforces these rules and not the app, see [ADR 6](adr/0006-decisions-in-postgres.md).

## Results on Databricks

I measured these on 25 December 2026. So far the app has only run in the test target, on 162 alerts. In dev all 2,938
alerts are published, but nobody has decided on them yet.

| | |
|---|---|
| Decisions made by the test script and by hand | 17, all stored once and copied once |
| Labels that match the latest decision | All: 9 fraud, 3 cleared, and none for the 3 still escalated |
| Publishing 2,938 alerts | 37 seconds, plus about 2 minutes for the job to start |
| A second run without new data | Changes nothing. Every status, decision and alert is identical |
| Opening an alert, seen from India | 0.29 s, of which 0.26 s is the way to the app and back |
| First answer when the database was asleep | 2.2 to 2.4 s |
| Answer while the database is switched off | 3.3 s, with the reason |
| Starting the app | 194 to 215 s |

They're test decisions, so `gold.review_results` doesn't say anything about the model yet.

### Quota

From `system.billing.usage` and the audit log, 22 to 24 December 2026:

| | DBU an hour |
|---|---|
| A running app, medium size | 0.5, for the time it runs |
| An awake database | 0.23 |
| A stopped app, a database that is asleep or switched off | 0 |

- One evening of testing used 0.19 DBU for 21 minutes of the app, and 0.14 for the database.
- The database only falls asleep after 24 idle hours, so opening the app once can cost 5.5 DBU. If you switch it off
  by hand, billing ends about 20 seconds later:

  ```bash
  databricks postgres update-endpoint \
    projects/upi-sentinel/branches/production/endpoints/primary spec.disabled \
    --json '{"spec": {"disabled": true}}' -p upi-sentinel
  ```

  The next `sync_review` run switches it on again.
- The page doesn't refresh by itself and the app keeps no idle connection, so a forgotten tab doesn't keep the
  database awake.
- A demo uses about 0.73 DBU an hour. If you forget to switch both off, that's about 17.5 in a day.

## Edge cases

The tests use a real Postgres, and a real browser for the page. The ones with a star were also tested on Databricks,
either by `tests/databricks/review_app.py` or by hand.

| Case | Result |
|---|---|
| Double click, or the same request sent 5 times at once * | One decision |
| The connection breaks before the decision is stored | Tried again, stored once |
| The connection breaks after it is stored, before the answer arrives | Tried again, recognised by its id, stored once |
| The database is down for longer than 20 seconds | The page says that the decision is not confirmed, and "Send it again" sends the same one |
| Two analysts on one alert * | The second one is refused and sees who was first |
| Several decisions at the same moment * | Exactly one is stored |
| The database is asleep * | The answer takes longer |
| The database is switched off while the app is in use * | The page says so within 4 seconds and names the job that switches it on. The app can't do that itself, because then it could manage the whole Lakebase project |
| The app starts while the database is down | It starts, and recovers by itself |
| No alerts, or none that match the filter | The page says which of the two it is |
| Nothing was ever published | The page says which job to run |
| An alert disappears from gold after a rebuild | Removed from the queue, unless someone decided on it |
| A better summary arrives after a decision | The text changes, and the decision stays |
| Publishing fails halfway | The queue stays as it was |
| Many alerts with the same score | Every page is complete, with no alert shown twice |
| HTML or SQL in a note or in the data * | Shown as text |
| A request that claims to come from someone else * | The signed-in name is stored |
| A page on another site sends a decision * | Refused |
| A name of one or two letters in a UPI address | Hidden completely |

## Limits

- While the database is down, the app answers with status 500 and not 503. That looks wrong, but Databricks Apps
  repeats a request twice after a 503, and the analyst waited 9 seconds instead of 3.
- For up to 5 seconds after the database is switched on, the app may still say that it's off.
- Databricks gives a new app the right to create schemas in its database. The first `sync_review` run takes it away.
- New alerts only appear after a `sync_review` run.
- Blocking is a verdict. No payment gets stopped, because there's no payment system behind this.
- Everyone who can open the app can decide. There are no separate roles for juniors and seniors.
- On Free Edition an app stops 24 hours after its start, and you have to start it again.
- The app has a single identity in the database, so the database trusts the name that the app passes on. Databricks
  sets that name and removes any that a browser sends.
- There are labels for alerts only, see [ADR 6](adr/0006-decisions-in-postgres.md).

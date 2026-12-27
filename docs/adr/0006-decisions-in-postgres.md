# ADR 6: Decide in Postgres, copy the decisions back

Status: accepted, December 2026

## Context

Analysts open one alert at a time, decide in seconds and can get in each other's way. Delta is made for large
scans and not for lots of tiny transactions, so the review queue lives in Lakebase, which is Postgres. That left
me with three questions.

**How do alerts get there, and decisions back?**

| Option | Problem |
|---|---|
| Synced tables | Read-only in Postgres, so the status needs a second table. Each sync is its own pipeline, and I can't test it locally |
| The app reads the lakehouse directly | Every page needs a SQL warehouse, and nothing prevents collisions |
| A job that copies both ways | Alerts arrive when the job runs, not at once |

**What if two people work on the same alert?** I could lock an alert while someone reads it, but then it stays
locked when they go for lunch. With "last write wins", the first decision is simply gone and nobody is told.

**Who enforces the rules?** The app could. But then one bug in the app can change the history.

## Decision

- One job, `sync_review`, copies both ways. First decisions to `silver.decisions`, then new and changed alerts to
  Postgres, so the database only has to wake up once.
- Every alert has a version. A decision names the version that the analyst was looking at. If it's outdated,
  nothing is stored and they see who decided what.
- The browser gives each decision an id. If the answer gets lost on the way, the same id is sent again, and the
  database stores it only once.
- Decisions are only ever added. Changing your mind adds a second one, with a note, and the latest one counts.
- All of this happens in one database function, `review.decide`. The app can read the two tables and call that
  function. It can't write to a table directly.
- UPI addresses are masked before they leave the lakehouse.

## Consequences

- A bug in the app can't skip the version check or rewrite history.
- The rules work on any Postgres, so I can test them on a laptop and in CI.
- New alerts show up only after the next `sync_review` run.
- Only flagged payments are ever reviewed. The labels tell me how often an alert was right, but nothing about the
  fraud that the model missed. For training I'd need a random sample as well.

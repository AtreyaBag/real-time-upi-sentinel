# ADR 6: Decide in Postgres, and copy decisions back

Status: accepted, December 2026

## Context

Analysts open one alert at a time, decide in seconds, and may collide with each other. Delta tables
are built for large scans, not for many small transactions, so the review queue lives in Lakebase,
which is Postgres. That leaves three questions.

**How do alerts get there, and decisions back?**

| Option | Problem |
|---|---|
| Synced tables | They are read-only in Postgres, so the status needs a second table. Each sync is a pipeline of its own, and it cannot be tested locally |
| The app reads the lakehouse directly | Each page needs a SQL warehouse, and collisions cannot be prevented |
| A job that copies both ways | Alerts arrive when the job runs, not at once |

**How are collisions prevented?** Locking an alert while someone reads it leaves it locked when they
walk away. Keeping only the last write loses the first analyst's decision without a word.

**Who enforces the rules?** The app could, but then any mistake in the app could change the history.

## Decision

- **One job copies both ways.** `sync_review` first copies decisions to `silver.decisions`, then sends
  new and changed alerts. One run wakes the database once.
- **Every alert has a version.** A decision names the version that the analyst saw. If it is no longer
  the current one, nothing is stored, and the analyst sees who decided what.
- **Every decision has an id, made by the browser.** If the answer gets lost, the same id is sent
  again and the database stores it only once.
- **Decisions are only ever added.** Changing one adds a second decision, with a note. The latest one
  is the label.
- **The database enforces all of this** in one function, `review.decide`. The app may read the two
  tables and call that function. It cannot write to a table directly.
- UPI addresses are masked before they leave the lakehouse.

## Consequences

- A mistake in the app cannot skip the version check or rewrite history.
- The rules can be tested against any Postgres, so the tests run on a laptop and in CI.
- An analyst sees new alerts only after the next `sync_review` run.
- Only flagged payments are ever reviewed. The labels say how often an alert was right, but not what
  the model missed, so they cannot replace a random sample as training data.

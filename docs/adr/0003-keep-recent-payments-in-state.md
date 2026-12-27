# ADR 3: Keep each account's recent payments in Spark state

Status: accepted, December 2026

## Context

A feature like "five payments in the last five minutes" has to be true for the moment of that payment. It has to
be ready within seconds, and it has to be the same number in training and in live scoring.

| Option | Problem |
|---|---|
| Sliding window aggregates | One row per window instead of per payment, and the value includes payments made later in the window |
| Join the stream with an aggregate table | The table is only as fresh as its last refresh, so a burst that is happening right now is invisible |
| Join the stream with itself on time | One join per window, and no distinct counts or "last location" |
| `transformWithState` | Custom code, and Python workers |

## Decision

`transformWithState`, in two steps, because every payment touches two accounts:

1. Keyed by payee: who else paid this payee in the last hour?
2. Keyed by account: the payer's last 30 days, plus money received in the last 6 hours. A payment goes to its
   payer, who gets the features, and also to a personal payee, who just remembers it. Without that second part a
   mule account passing money on would look normal.

The state holds the raw recent payments and no running totals. Each window is calculated from the payments
strictly before the current one, so the order in which they arrive doesn't matter. The feature code itself is
plain Python, and the same functions run in tests, training data and the live stream.

## Consequences

- The state has a limit: 30 days plus one day of slack for payments made, a few hours for payments received. Old
  entries are only dropped when the account is used again, so an inactive account keeps its last ones.
- Payments with the same key are processed one after another. At real volume the biggest merchants would become
  hot keys, and their one-hour list would have to turn into counts per minute.
- Features are never revised. If a payment arrives late, its own features are right, but payments that were
  scored without it stay as they are. A real decision couldn't be taken back either.
- A payment that is more than a day late may miss the oldest part of its history.
- Changing what the state holds means rebuilding the feature tables.

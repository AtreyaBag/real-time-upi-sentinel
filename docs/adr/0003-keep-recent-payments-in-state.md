# ADR 3: Keep each account's recent payments in Spark state

Status: accepted, December 2026

## Context

A fraud feature must describe the moment of the payment, such as "five payments in the last five
minutes". It must also be ready within seconds, and be the same in training and in live scoring.

| Option | Problem |
|---|---|
| Sliding window aggregates | One row per window, not per payment. The value also includes payments made later in the window |
| Stream joined with an aggregate table | The table is as old as its last refresh, so a burst in progress is not visible |
| Stream joined with itself on time | One join per window, and no distinct counts or "last location" |
| `transformWithState` | Needs custom code, and Python workers |

## Decision

Use `transformWithState` in two steps, because a payment belongs to two accounts:

1. Keyed by payee: who else paid this payee in the last hour.
2. Keyed by account: the payer's last 30 days, plus money received in the last 6 hours. Each payment
   is sent to its payer, who gets the features, and to a personal payee, who only remembers it. This
   is what reveals a mule account passing money on.

State holds the raw recent payments, not running totals. Every window is then calculated from
payments strictly before the current one, whatever order they arrive in. The feature code is plain
Python and runs the same in tests, training data and the live stream.

## Consequences

- State is bounded: 30 days plus one day of slack for an account's payments, and hours for received
  ones. Entries are dropped when the account is next used, so an inactive account keeps its last
  ones.
- Payments on one key are processed one after the other. At real volume the largest merchants would
  become hot keys. Their one-hour list would have to become counts per minute.
- Features are never revised. A payment that arrives late gets correct features, but payments already
  scored without it stay as they are, like a real decision.
- A payment over a day late may miss the oldest part of its history.
- Changing what the state holds requires a rebuild of the feature tables.

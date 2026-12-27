# ADR 2: Remember every payment id to remove repeats

Status: accepted, December 2026

## Context

The same payment can arrive twice: in one file, a few minutes later, or months later when somebody reloads an
old period. If a repeat gets through, the money is counted twice and every fraud feature built on it is off.

A stream can only spot a repeat while it still remembers the first copy. I looked at four ways to do that:

| Option | Problem |
|---|---|
| Watermark on event time | Silently drops late payments, and any history loaded after newer data |
| Watermark on arrival time | Drops nothing, but misses a repeat that comes after the window |
| Merge on `txn_id` (AUTO CDC type 1) | Exact, but the table isn't append-only any more, so streams reading it need its change feed |
| Remember every id | Exact and append-only, but the state grows with every payment |

## Decision

Remember every id: `dropDuplicates(["txn_id"])`, no watermark.

My first version had a 7-day window on arrival time. Then I checked it against my own
[definition of done](../definition-of-done.md) and realised that a repeat after 8 days would show up twice.

## Consequences

- A payment is in the table once, no matter when the repeat arrives, and late data is never dropped.
- The state holds one id per payment, about 360,000 for a simulated month. This would not work for real UPI,
  which is over 25 billion payments a month. There I'd use a window on arrival time, plus a merge on `txn_id`
  for anything older.
- If the deduplication logic changes, `silver.payments` has to be rebuilt.

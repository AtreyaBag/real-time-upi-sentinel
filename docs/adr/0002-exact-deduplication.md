# ADR 2: Remember every payment id when removing repeats

Status: accepted, December 2026

## Context

Payments can arrive twice: within a file, minutes later, or months later when a period is loaded
again. A repeat that slips through counts money twice and distorts every fraud feature.

A stream can only spot a repeat if it still remembers the first copy. The options were:

| Option | Problem |
|---|---|
| Watermark on event time | Silently drops late payments, and all history loaded after newer data |
| Watermark on arrival time | Loses nothing, but misses a repeat that comes after the window |
| Merge on `txn_id` (AUTO CDC type 1) | Exact, but the table is no longer append-only, so streams that read it need its change feed |
| Remember every id | Exact and append-only, but state grows with each payment |

## Decision

Remember every id: `dropDuplicates(["txn_id"])` without a watermark.

The first version used a 7-day window on arrival time. Review against the
[definition of done](../definition-of-done.md) showed that a repeat after 8 days would appear twice.

## Consequences

- Each payment appears once, whenever its repeat arrives, and late data is never dropped.
- State holds one id per payment, about 360,000 for each simulated month. At real UPI volume, over
  25 billion payments a month, this would not be affordable. There, use a window on arrival time plus
  a merge on `txn_id` for anything older.
- Changing the deduplication logic later requires a rebuild of `silver.payments`.

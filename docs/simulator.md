# Payment simulator

Generates UPI payments with labelled fraud, so detection can be scored against known answers. It is
plain Python with no dependencies. A month of data for 5,000 customers is about 360,000 payments.

```bash
uv run simulate --output ./out --start 2026-12-01 --days 1   # local files
uv run simulate --output ./out --live-minutes 10             # from now, in real time
```

On Databricks, the `simulate_payments` job writes to the `landing` volume:

| Folder | Contents |
|---|---|
| `payments/` | Payment events as JSON lines, one file per hour of arrival (10 seconds in live mode) |
| `customers/`, `merchants/` | Profile snapshot, then each change, with a growing `version` |
| `labels/` | Fraud answers: `txn_id`, `pattern`, `episode_id`. For scoring only, never a pipeline input |
| `manifests/` | Row counts per run, to reconcile the bronze and silver tables against |

```bash
databricks bundle run simulate_payments -t test -p upi-sentinel
```

The default 30-day run takes about 5 minutes on Free Edition serverless compute and writes 117 MB.
It produced the same row, payment and fraud counts as a local run with the same seed.

## Fraud patterns, and honest behaviour that looks the same

| Pattern | Fraud | Honest look-alike |
|---|---|---|
| `mule_account` | 12 to 35 victims pay one account within 2 hours, which sends the money on | A group collection for a trip or gift |
| `rapid_burst` | 8 to 20 payments from one account, seconds apart | Several small purchases at a market |
| `device_swap` | Large transfers from a device never seen before | A real phone upgrade, then a large transfer |
| `collect_scam` | A recently onboarded merchant requests money and the victim approves | Normal merchant collect requests, and new honest merchants |
| `impossible_travel` | A payment from over 700 km away, 4 to 25 minutes after a real one | A wrong location fix |

Collect requests come only from merchants, because NPCI
[ended them between people](https://yourstory.com/2025/08/npci-to-ends-p2p-collect-requests-on-upi-by-october-amid-fraud-concerns)
in October 2025.

## Delivery problems

About 1% of payments arrive 5 to 120 minutes late, 0.5% arrive twice and 0.2% are malformed (four
kinds). From a chosen date, payments gain an `app_version` field, to exercise schema evolution.
Malformed rows are never fraud, so every labelled payment can be scored.

## How realistic is it?

Measured on 30 days from 22 November 2026, with seed 7:

| | Simulated | Real UPI, October 2026 |
|---|---|---|
| Payments to merchants | 60% | 63% |
| Average payment to a merchant | ₹584 | ₹603 |
| Average payment to a person | ₹2,441 | ₹2,328 |

Real figures are calculated from [published totals](https://meetanshi.com/blog/upi-statistics/).

Fraud is 0.84% of payments. This is far above the real rate, so that there are enough examples to
learn from.

Four simple threshold rules (burst, fan-in, new device, travel speed) together reach 52% precision
and 56% recall. The fraud is therefore neither trivial nor hidden, and this is the baseline for
phase 3 to beat.

## Design choices

- **Everything derives from the seed.** Customer, device and profile history are functions of the
  seed and the time, so consecutive runs agree with each other without stored state.
- **Re-runs are safe.** The same window writes the same files with the same contents.
- **Labels stay apart.** No field in the feeds reveals the answer, and a test checks this.

## Limits

Patterns are designed by hand, so results show that the pipeline works, not how it would perform on
real fraud. Location is a point near the city centre, and there are no balances.

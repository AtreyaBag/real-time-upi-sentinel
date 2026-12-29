# Payment simulator

I couldn't use real UPI data, so I wrote a simulator. It creates payments with labelled fraud, which means I can check
the detection against known answers. It's plain Python without any dependencies. A month for 5,000 customers is about
360,000 payments.

```bash
uv run simulate --output ./out --start 2026-12-01 --days 1   # local files
uv run simulate --output ./out --live-minutes 10             # from now, in real time
```

On Databricks, the `simulate_payments` job writes to the `landing` volume:

| Folder | Contents |
|---|---|
| `payments/` | Payments as JSON lines, one file per hour of arrival (10 seconds in live mode) |
| `customers/`, `merchants/` | Profile snapshot, then each change, with a growing `version` |
| `labels/` | The answers: `txn_id`, `pattern`, `episode_id`. The pipeline never reads them |
| `manifests/` | Row counts per run, which bronze and silver have to match |

```bash
databricks bundle run simulate_payments -t test -p upi-sentinel
```

By default that's 30 days, which takes about 5 minutes on Free Edition's serverless compute and writes 117 MB. A local
run with the same seed gave the same number of rows, payments and frauds.

## Fraud, and honest payments that look like it

| Pattern | Fraud | Honest look-alike |
|---|---|---|
| `mule_account` | 12 to 35 victims pay one account within 2 hours, which sends the money on | A group collection for a trip or gift |
| `rapid_burst` | 8 to 20 payments from one account, seconds apart | Several small purchases at a market |
| `device_swap` | Large transfers from a device never seen before | A real phone upgrade, then a large transfer |
| `collect_scam` | A recently onboarded merchant requests money and the victim approves | Normal merchant collect requests, and new honest merchants |
| `impossible_travel` | A payment from over 700 km away, 4 to 25 minutes after a real one | A wrong location fix |

Only merchants send collect requests, because NPCI [ended them between
people](https://yourstory.com/2025/08/npci-to-ends-p2p-collect-requests-on-upi-by-october-amid-fraud-concerns) in
October 2025.

## Delivery problems

About 1% of payments arrive 5 to 120 minutes late, 0.5% arrive twice and 0.2% are broken, in four different ways.
Broken rows are never fraud, so every labelled payment can be scored. From a date you choose, payments also get a
new field, `app_version`, to see how the pipeline copes with it.

## Compared with real UPI

I compared 30 days from 22 November 2026, with seed 7:

| | Simulated | Real UPI, October 2026 |
|---|---|---|
| Payments to merchants | 60% | 63% |
| Average payment to a merchant | ₹584 | ₹603 |
| Average payment to a person | ₹2,441 | ₹2,328 |

The real numbers are calculated from [published totals](https://meetanshi.com/blog/upi-statistics/).

0.84% of the payments are fraud. That's far above the real rate, but the model needs enough examples to learn from.

I also wanted to know if the fraud is too easy to find. Four simple threshold rules (burst, fan-in, new device, travel
speed) together get 52% precision and 56% recall, so it isn't, but it doesn't go unnoticed
either. That's also the baseline for the model.

## How it works

Everything comes from the seed. A customer, their devices and the history of their profile are functions of the seed
and the time, so two runs in a row fit together without storing anything in between. If you run the same window again,
you get the same files with the same contents.

The labels are kept apart. No field in the feeds gives the answer away, and there's a test for that.

## Limits

I designed the fraud patterns by hand. So good results here don't mean that it would do as well on real fraud.
Locations are points near a city centre, and accounts have no balance.

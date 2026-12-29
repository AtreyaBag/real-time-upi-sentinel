# Spark tuning

On Databricks Free Edition everything is serverless, and you can't change most Spark settings. I still wanted to know
what they do, so I ran these experiments on open-source Spark, with 100 million payments that look like my silver
tables.

| Question | Answer |
|---|---|
| One merchant gets half of all payments, and the join waits for one task | [Let Spark split it](#1-one-merchant-with-half-of-all-payments): 76 to 54 seconds |
| Join with a small table | [Broadcast it](#2-which-join): 58 to 21 seconds. Spark already does |
| How many shuffle partitions? | [The default is fine](#3-how-many-shuffle-partitions). Only far too few really hurt: 77 seconds instead of 61 |
| 20,000 small files | [Compact them](#4-small-files): 23 to 11 seconds |
| Find one customer | [Cluster by customer](#5-which-files-can-be-skipped): 11 seconds to about 1. But one day then takes three times as long |
| A function in Python | [Write it in SQL](#6-python-or-built-in-functions): 58 to 24 seconds |

## What did not help

I had expected more from some of these:

- Salting works, but Spark's own fix is just a setting and was at least as fast. Salting every key even made the join
  1.7 times slower.
- With only 10% of the payments on one merchant, there's nothing to fix. No variant was faster.
- For a large sort, letting Spark merge 2,000 partitions took longer than just leaving them.
- Partitioning by day didn't help, because payments arrive in the order of time and each file already holds about one
  day.
- Arrow made a simple Python function slower.

## How it was measured

- Spark 4.3.0 and Delta 4.5.0 in Docker, with 4 cores and 8 GB of memory for Spark.
- The variants of an experiment differ in one thing only. Each runs three times, or five if it's quick, after a
  warm-up round that doesn't count. Every round starts with a different variant.
- All variants must give the same result. Each query returns the number of rows and a fingerprint of all values, and
  the experiment stops if two of them differ.
- The tables show the median and the range of all runs. The query plans and the numbers of every stage are in
  [`benchmarks/results`](../benchmarks/results).

There's quite a bit of noise. In the first experiment, two variants happened to run with exactly the same plan. Their
medians were 68 and 64 seconds, and single runs took between 62 and 80. So I don't read anything into a difference of
less than about 10%.

```bash
docker build -t upi-benchmarks benchmarks
docker run --rm -v "$PWD/benchmarks:/benchmarks" -v "$PWD/data:/data" upi-benchmarks run.py all
```

This needs about 40 GB of disk and three hours. For a quick try, add `--rows 1000000 --runs 1`. Afterwards
`python3 benchmarks/report.py` writes the numbers into this page.

<!-- tables -->
| Table | Files | Size | Time to write |
|---|---|---|---|
| `payments` | 33 | 4,442 MB | 187 s |
| `profiles` | 8 | 434 MB | 20 s |
| `merchants` | 4 | 3 MB | 2 s |
| `payments_small_files` | 20,033 | 4,508 MB | 307 s |
| `payments_compacted` | 44 | 4,430 MB | 123 s |
| `payments_by_day` | 85 | 4,442 MB | 93 s |
| `payments_clustered` | 42 | 2,831 MB | 274 s |
| `payments_clustered_both` | 42 | 4,543 MB | 276 s |
<!-- end -->

## 1. One merchant with half of all payments

This is the join from my silver layer: each payment gets the payee's profile as it was at that moment. Spark sends
all rows with the same payee to the same task. So if one merchant has half of the rows, one task does half of the
work while the other cores wait.

<!-- skew -->
| Variant | Median | Range | Against the first | Longest task after the shuffle | Sent between tasks | Spilled to disk |
|---|---|---|---|---|---|---|
| 10%: no fix | 67.7 s | 62.0 to 68.2 s | 1.0x | 7.1 s, usual 2.7 s | 3.2 GB | none |
| 10%: Spark splits it | 63.8 s | 62.6 to 80.4 s | 1.1x | 7.4 s, usual 2.6 s | 3.2 GB | none |
| 10%: salt the hot key | 66.2 s | 66.1 to 72.3 s | 1.0x | 4.3 s, usual 2.8 s | 3.3 GB | none |
| 50%: no fix | 75.7 s | 74.5 to 83.3 s | 1.0x | 35.1 s, usual 2.4 s | 2.6 GB | 0.2 GB |
| 50%: Spark splits it | 54.2 s | 52.9 to 61.1 s | 1.4x | 3.1 s, usual 2.4 s | 2.6 GB | none |
| 50%: salt the hot key | 59.0 s | 56.3 to 61.0 s | 1.3x | 5.8 s, usual 2.4 s | 2.9 GB | none |
| 50%: salt every key | 126.3 s | 119.3 to 130.7 s | 0.6x | 6.7 s, usual 0.9 s | 11.5 GB | none |
<!-- end -->

Without a fix, the largest task ran for 35 seconds and had to spill to disk, while a usual one took 2.4. With
`spark.sql.adaptive.skewJoin.enabled`, which is on by default, Spark looks at the size of each partition after the
shuffle and splits the large one. You can see it in the plan, which then says `SortMergeJoin(skew=true)`.

These are the tasks of the join in the Spark UI. Without a fix, three cores wait for the last one:

![The tasks of the join without a fix: one runs far longer than all others](images/tuning-skew-before.png)

With Spark's fix, all cores work until the end:

![The tasks of the join when Spark splits the large partition: all are about equally long](images/tuning-skew-after.png)

At 10% Spark didn't change anything. It only calls a partition skewed from 256 MB, and this one stayed below that,
so the plan is the same with and without the setting.

On a bigger cluster skew hurts more. With 4 cores a merchant needs more than a quarter of the rows before the others
have to wait. With 100 cores 1% is enough.

Salting every key copies all 11 million profiles 16 times. That's why it sent 11.5 GB between the tasks instead of
2.6 GB.

## 2. Which join?

The small table has 500,000 merchants (3 MB on disk), the large one 11 million profiles (434 MB).

<!-- joins -->
| Variant | Median | Range | Against the first | Sent between tasks | Spilled to disk |
|---|---|---|---|---|---|
| small table: sort-merge | 58.1 s | 54.5 to 64.8 s | 1.0x | 2.2 GB | none |
| small table: broadcast | 21.1 s | 17.3 to 21.5 s | 2.8x | 0.0 GB | none |
| large table: sort-merge | 64.2 s | 59.6 to 64.8 s | 1.0x | 3.3 GB | none |
| large table: broadcast | 48.5 s | 44.3 to 51.4 s | 1.3x | 0.0 GB | none |
| small table: Spark decides | 18.9 s | 16.8 to 20.9 s | 3.1x | 0.0 GB | none |
<!-- end -->

A sort-merge join shuffles and sorts both tables. In a broadcast join each task gets the whole small table, so the 100
million payments can stay where they are and nothing is shuffled. Up to 10 MB Spark chooses this by itself.

I still wouldn't always broadcast, because every machine has to hold the whole table in memory. With 8 GB the large
table fits and is still faster. With 4, 3 and 2 GB the query died with `Not enough memory to build and broadcast the
table`. The sort-merge join needed about a minute with each of them, even with 2 GB ([one run
each](../benchmarks/results/memory.json) after a warm-up).

## 3. How many shuffle partitions?

The query looks for the time since each customer's previous payment, so Spark has to sort all of them.

<!-- partitions -->
| Variant | Median | Range | Against the first | Longest task after the shuffle | Spilled to disk |
|---|---|---|---|---|---|
| 4 partitions | 77.0 s | 76.0 to 78.7 s | 1.0x | 63.8 s, usual 58.8 s | 1.7 GB |
| 32 partitions | 63.8 s | 63.3 to 67.9 s | 1.2x | 6.3 s, usual 5.9 s | none |
| 200 partitions | 60.7 s | 60.2 to 66.2 s | 1.3x | 1.5 s, usual 0.9 s | none |
| 2000 partitions | 61.2 s | 59.2 to 61.9 s | 1.3x | 0.2 s, usual 0.1 s | none |
| Spark merges 2000 | 70.0 s | 67.6 to 71.9 s | 1.1x | 5.6 s, usual 5.0 s | none |
<!-- end -->

With 4 partitions, each task has to sort 25 million rows. It runs out of memory and writes 1.7 GB to disk. From 32 on
everything fits, and more partitions don't change much.

Spark's own merging (`coalescePartitions`) turned 2,000 partitions into 35 larger ones, and sorting those took
longer than sorting the 2,000 small ones. It's useful when there's little data. This is the same query for 1% of the
payments:

<!-- partitions_small -->
| Variant | Median | Range | Against the first | Longest task after the shuffle |
|---|---|---|---|---|
| 4 partitions | 1.6 s | 1.5 to 1.8 s | 1.0x | 0.3 s, usual 0.3 s |
| 200 partitions | 2.1 s | 2.0 to 2.4 s | 0.8x | 0.0 s, usual 0.0 s |
| 2000 partitions | 6.0 s | 5.0 to 6.6 s | 0.3x | 0.0 s, usual 0.0 s |
| Spark merges 2000 | 1.9 s | 1.9 to 2.1 s | 0.8x | 0.3 s, usual 0.3 s |
<!-- end -->

Here 2,000 tasks have almost nothing to do, and most of the time goes into starting them.

## 4. Small files

A stream leaves lots of small files behind. This is the same table, once with 5,000 payments per file and once after
`OPTIMIZE`.

<!-- files -->
| Variant | Median | Range | Against the first | Files read | Size of these files |
|---|---|---|---|---|---|
| small files | 22.7 s | 19.9 to 24.6 s | 1.0x | 20,033 | 4,508 MB |
| after OPTIMIZE | 11.0 s | 10.1 to 12.5 s | 2.1x | 44 | 4,430 MB |
<!-- end -->

It's about the same amount of data, but Spark has to open 20,033 files instead of 44 and needs 647 tasks instead of
43. `OPTIMIZE` itself took 123 seconds, so it's worth it after about ten queries like this.

## 5. Which files can be skipped?

For every file, Delta keeps the smallest and largest value of each column, and skips the files that can't match.

<!-- layout -->
| Variant | Median | Range | Against the first | Files read | Size of these files |
|---|---|---|---|---|---|
| one day: as loaded | 2.2 s | 2.1 to 2.5 s | 1.0x | 2 | 269 MB |
| one day: partitioned by day | 1.9 s | 1.9 to 2.1 s | 1.1x | 2 | 148 MB |
| one day: clustered by customer | 7.3 s | 6.5 to 8.0 s | 0.3x | 42 | 2,831 MB |
| one day: clustered by both | 3.1 s | 2.9 to 4.0 s | 0.7x | 10 | 1,079 MB |
| one customer: as loaded | 11.4 s | 10.3 to 11.9 s | 1.0x | 33 | 4,442 MB |
| one customer: partitioned by day | 10.6 s | 9.2 to 14.4 s | 1.1x | 72 | 4,442 MB |
| one customer: clustered by customer | 1.2 s | 1.1 to 1.4 s | 9.7x | 1 | 70 MB |
| one customer: clustered by both | 2.3 s | 1.9 to 2.6 s | 4.9x | 6 | 605 MB |
| everything: as loaded | 11.2 s | 9.3 to 13.0 s | 1.0x | 33 | 4,442 MB |
| everything: partitioned by day | 10.4 s | 8.3 to 13.7 s | 1.1x | 85 | 4,442 MB |
| everything: clustered by customer | 11.8 s | 9.2 to 13.8 s | 1.0x | 42 | 2,831 MB |
| everything: clustered by both | 9.8 s | 9.1 to 13.4 s | 1.1x | 42 | 4,543 MB |
<!-- end -->

The time depends on how many files have to be read.

- Clustered by customer, each customer is in one file and Spark skips 41 of 42. But now every file has payments from
  every day, so a question about one day can't skip any.
- Clustered by both, neither question is the fastest and neither is slow.
- Partitioned by day, Spark skipped no more files than in the table as loaded, even though the query for it also names
  the partition.
- If everything is read anyway, the layout makes no difference beyond the noise.

My own payment tables are clustered by time, which is good for questions about days. If analysts mostly looked for
customers, I'd cluster by customer.

## 6. Python or built-in functions?

The function hides the name in a UPI address, like the mask in this project does.

<!-- functions -->
| Variant | Median | Range | Against the first |
|---|---|---|---|
| Python, row by row | 58.2 s | 56.1 to 58.2 s | 1.0x |
| Python, sent with Arrow | 67.2 s | 65.9 to 69.9 s | 0.9x |
| pandas | 54.3 s | 51.0 to 55.5 s | 1.1x |
| Arrow functions | 43.4 s | 43.3 to 49.5 s | 1.3x |
| built-in SQL | 23.9 s | 23.6 to 25.6 s | 2.4x |
<!-- end -->

A built-in function runs inside the code that Spark generates. For all the others, 100 million addresses have to go
to a Python process and back, which is `BatchEvalPython` or `ArrowEvalPython` in the plan. Arrow makes the trip
cheaper, but that only helps if the function also works on whole columns. That's why my masks are written in SQL.

## Limits

- It's one machine with 4 cores. On a cluster, shuffled data also has to cross the network, so avoiding a shuffle
  saves even more.
- It's a virtual machine too, and its speed changes over the hours. Only compare times within one experiment.
- I made up the skew. Normally the busiest merchant gets 0.8% of these payments, and the query moves 10% or 50% to
  it.
- Databricks has its own engine, Photon, and other defaults. I'd expect the same reasons to hold there, but other
  numbers.

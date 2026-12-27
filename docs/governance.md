# Who sees what

All the data is made up, but I treat it as if it were real. Customers have names, phone numbers and account numbers,
and every payment has addresses, a device and a location.

| Group | Sees | Who |
|---|---|---|
| `upi_pii_readers` | Real values in every table | Me, and the account that runs the jobs |
| `upi_analysts` | Silver, gold and ops, with personal data masked | Analysts |
| Everybody else | Nothing | |

| Kind of data | Real value | What everybody else sees |
|---|---|---|
| UPI address, email address | `ravi.kumar@okbank` | `ra***@okbank` |
| Phone and account number | `+91-0123456789` | `******6789` |
| Name of a person | `Ravi Kumar` | `R***` |
| Device, note, rejected row as received | `dev-4711` | `***` |
| Location | `18.52` | nothing |

Shop names and all ids stay visible, so analysts can still join tables and count.

## How it works

It's all done by `govern`, the last task of `refresh_lakehouse`:

```mermaid
flowchart LR
  m[Create masks<br>and policies] --> t[Tag personal<br>columns] --> s{Scan all<br>other text}
  s -->|nothing found| g[Grant analysts<br>each table by name]
  s -->|something found| r[Take the analysts'<br>access away, fail]
```

Each column gets a tag that says what it holds, and one policy per kind of data masks every column with that tag.
The reasons are in [ADR 7](adr/0007-mask-by-tag.md) and the code is in
[`governance.py`](../src/upi_sentinel/governance.py).

## Results on Databricks

In the test target, the `masking_test` job reads everything twice. Once as somebody who sees real values, and once as
`upi-sentinel-no-access`, an account that is only an analyst. All 121 checks passed on 26 December 2026:

| Checked as an analyst | Result |
|---|---|
| Every personal column of every silver and gold table and view | No real value, and no value missing |
| Number of rows in each table | The same as for a reader |
| Bronze, 25 internal tables of the pipeline, its event log | Refused |
| Raw files: reading and listing | Refused |
| Searching for a customer by their real address | 0 found |
| Reading an older version of a masked table | Refused |
| Removing a tag or a policy, changing a mask, granting access, deleting data | Refused |

Analysts get each table by name, so a new one stays closed to them until the next refresh has scanned and tagged it.
Views need no masks of their own, because they follow the rights of whoever reads them and not those of the owner.

The tests also found a few things I hadn't thought of:

- The scan stopped a real leak. The pipeline's event log is a normal table in silver, and it contains the email
  address of whoever started an update. On the very first run the scan took away the analysts' access before anyone
  could see it. Event logs are now closed, like the pipeline's other internal tables.
- It also raised a false alarm, because a test column had a long number in its name. Now it only looks at values.
- When I took myself out of `upi_pii_readers`, the pipeline refused to start, as it should.

## Limits

- The full test only runs in the test target. Dev and prod have the same code, and every refresh checks their tags and
  scans their data, but nobody has read them as an analyst.
- A mask keeps a little of each value, so the data is hidden but not anonymous.
- The scan finds addresses and long numbers. A name in a new column would get past it.
- After adding somebody to a group or removing them, it took 3 to 4 minutes to have an effect.
- Files in the landing volume can't be masked. Only the deploy account and I can open them.
- There's no account console in Free Edition, so I manage groups and accounts with the CLI.

# Who sees what

All data is synthetic, but it is treated as if it were real. Customers have names, phone numbers and
account numbers, and every payment has addresses, a device and a place.

| Group | Sees | Who |
|---|---|---|
| `upi_pii_readers` | Real values in every table | The owner, and the account that runs the jobs |
| `upi_analysts` | Silver, gold and ops, with personal data masked | Analysts |
| Everybody else | Nothing | |

| Kind of data | Real value | Everybody but readers sees |
|---|---|---|
| UPI address, email address | `ravi.kumar@okbank` | `ra***@okbank` |
| Phone and account number | `+91-0123456789` | `******6789` |
| Name of a person | `Ravi Kumar` | `R***` |
| Device, note, rejected row as received | `dev-4711` | `***` |
| Location | `18.52` | nothing |

The names of shops and all ids stay visible, so analysts can still join tables and count.

## How it works

`govern` is the last task of `refresh_lakehouse`:

```mermaid
flowchart LR
  m[Create masks<br>and policies] --> t[Tag personal<br>columns] --> s{Scan all<br>other text}
  s -->|nothing found| g[Grant analysts<br>each table by name]
  s -->|something found| r[Take the analysts'<br>access away, fail]
```

A column gets a tag that says what it holds, and one policy for each kind of data masks all columns
with that tag. Why it is done like this: [ADR 7](adr/0007-mask-by-tag.md). The code is in
[`governance.py`](../src/upi_sentinel/governance.py).

## Results on Databricks

The `masking_test` job (test target) reads everything twice: once as somebody who sees real values, and
once as `upi-sentinel-no-access`, an account that is only an analyst. On 26 December 2026 all 121 checks
passed:

| Checked as an analyst | Result |
|---|---|
| Every personal column of every silver and gold table and view | No real value, and no value missing |
| Number of rows in each table | The same as for a reader |
| Bronze, 25 internal tables of the pipeline, its event log | Refused |
| Raw files: reading and listing | Refused |
| Searching for a customer by their real address | 0 found |
| Reading an older version of a masked table | Refused |
| Removing a tag or a policy, changing a mask, granting access, deleting data | Refused |

A table that is new stays closed to analysts until the next refresh has scanned and tagged it, because
they get each table by name.

A view follows the rights of whoever reads it, not those of its owner, so views need no masks of their
own.

What the tests found on the way:

- **The scan stopped a real leak.** The pipeline's event log is an ordinary table in silver, and it holds
  the email address of whoever started an update. The first run took the analysts' access away before
  they could see it. Event logs are now closed like the other internal tables.
- **It also raised one false alarm**, because a test column had a long number in its name. The scan now
  looks at values only.
- **The pipeline refuses to start** for somebody who sees masks. This was tried by taking the owner out
  of `upi_pii_readers`.

## Limits

- The full test runs in the test target only. Dev and prod get the same code, and every refresh checks
  their tags and scans their data, but nobody has read them as an analyst.
- A mask keeps a little of each value. The data is hidden, not anonymous.
- The scan finds addresses and long numbers. It would not notice a name in a new column.
- Adding somebody to a group, or removing them, took 3 to 4 minutes to work.
- Files in the landing volume cannot be masked. They are closed to everybody except the owner and the
  deploy account.
- Free Edition has no account console, so groups and accounts are managed with the CLI.

# ADR 7: Tag personal data and mask it by tag

Status: accepted, December 2026

## Context

Payments have UPI addresses, devices and locations. Customer profiles have names, phone numbers and account
numbers. Analysts need these tables but not those values. The hard part is that data gets copied from layer to
layer, new columns can turn up any time, and rejected rows are kept exactly as they came in.

| Option | Problem |
|---|---|
| Masked copies of the tables | Twice as many tables, and each new one is a chance to forget something |
| Masking views | Same problem, and anyone who can reach the table still sees everything |
| A mask on each column (`SET MASK`) | A new table starts without one, and nobody notices |
| A tag on each column, and one policy per kind of data | Forget the tag and the column is visible |

## Decision

Tags, plus something that catches a forgotten one.

- The tag says what a column holds, like `address` or `number`. There are five kinds, and one policy for each
  masks every column with that tag in the whole catalog.
- Everyone is masked except the group `upi_pii_readers`. That way a new user starts without access. It applies to
  the owner of the tables too.
- After each refresh a scan goes through all text in untagged columns and looks for UPI addresses, email
  addresses, phone numbers and account numbers.
- If it finds something, analysts lose access to the whole catalog until it's fixed. I'd rather show nothing for
  an hour than a phone number.
- Analysts get access table by table and never to a schema, because a schema also contains the pipeline's
  internal copies and its event log.
- The pipeline refuses to start for someone who sees masks. Otherwise it would read `ra***@okbank` and store that
  as the real address, for good. I tried it, and that is exactly what happened.

## Consequences

- Filters and joins see the masked value too. An analyst can't search for a customer by address and has to use the
  customer id, which isn't masked.
- A mask keeps a little: two letters and the bank of an address, the last four digits of a number, the first
  letter of a name. Enough to talk about a case, but it isn't anonymous.
- Someone who is masked can't read older versions of a masked table at all.
- The scan knows patterns, not meaning. It wouldn't notice a name in a new column.
- Files in the landing volume can't be masked. Only the deploy account and I can open them.
- It took 3 to 4 minutes until a change in the group had an effect, both ways.

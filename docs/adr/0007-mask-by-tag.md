# ADR 7: Tag personal data, and mask it by tag

Status: accepted, December 2026

## Context

Payments carry UPI addresses, devices and locations, and customer profiles carry names, phone numbers
and account numbers. Analysts need the tables, but not those values. The data is copied from layer to
layer, new columns can arrive at any time, and rejected rows are kept exactly as received.

| Option | Problem |
|---|---|
| Masked copies of the tables | Twice the tables, and each new one is a chance to forget something |
| Views that mask | The same, and whoever can reach the table sees everything |
| A mask set on each column (`SET MASK`) | A new table starts without a mask, and nobody notices |
| A tag on each column, and one policy for each kind of data | A forgotten tag means a visible column |

## Decision

- **Tags say what a column holds**, such as `address` or `number`. One policy for each of the five
  kinds masks every column with that tag, in the whole catalog.
- **Everybody is masked, except one group.** The policies apply to all account users except
  `upi_pii_readers`, so a new user starts without access. This includes the owner of the tables.
- **A scan looks for what nobody tagged.** After each refresh it searches all text in untagged columns
  for UPI addresses, email addresses, phone and account numbers.
- **If the scan finds something, analysts lose access** to the whole catalog until it is fixed.
  Showing nothing for an hour is better than showing a phone number.
- **Analysts get tables one by one, never a schema.** A schema also holds the pipeline's internal copies
  and its event log.
- **The pipeline refuses to start for somebody who sees masks.** Otherwise it would read `ra***@okbank`
  and store that as the address, for good. A trial showed exactly that.

## Consequences

- Filters and joins use the masked value too. An analyst cannot search for a customer by address, and
  has to use the customer id, which is not masked.
- A mask keeps a little: two letters and the bank of an address, the last four digits of a number, the
  first letter of a name. That is enough to talk about a case, but it is not anonymous.
- Older versions of a masked table cannot be read by anybody who is masked.
- The scan knows patterns, not meaning. A name in a new column would not be found.
- Files in the landing volume have no masks. Only the deploy account and the owner can open them.
- A change in the group took 3 to 4 minutes to work, in both directions.

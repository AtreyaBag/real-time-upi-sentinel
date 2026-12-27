# Definition of done

I built this in phases, and this page says what "done" means for each of them. A phase is only done when every line
in its section and in the first one is true and checked. I can make a later phase stricter before it starts, but never
easier just to get it through.

## Every phase

- [ ] Lint, formatting and all tests pass in CI on `main`.
- [ ] Each business rule has a test that fails when the rule is broken, including its boundaries.
- [ ] Known edge cases are listed, and each one is tested or documented as a limit.
- [ ] It has run on Databricks from the deployed bundle, not only locally.
- [ ] A second run with no new data changes nothing.
- [ ] Results are measured and written down, not estimated.
- [ ] Docs match what was built, including limits.

## Phase 0: setup

- [x] The bundle validates for every target and deploys to dev.
- [x] Each platform feature the design depends on is checked, with the result recorded.

## Phase 1: payment simulator

- [x] The same seed gives identical files, and short windows add up to one long window.
- [x] All five fraud patterns appear, each with an honest look-alike.
- [x] No feed field reveals which payments are fraud.
- [x] Late, repeated and malformed rows are present and counted in a manifest.
- [x] The run on Databricks matches a local run with the same seed.

## Phase 2: bronze and silver

- [x] Every row that arrives is in bronze, including broken JSON and unknown fields.
- [x] Every bronze payment is in silver or in quarantine. None is lost.
- [x] Each quarantined row keeps what was received and every rule it failed.
- [x] Each payment appears once in silver, whether repeated in one file, across files or across runs.
- [x] Late payments, and history loaded after newer data, are kept.
- [x] A broken copy of a payment does not hide a good one.
- [x] Customer and merchant history has one current version, no gaps and no overlaps, even when
      changes arrive out of order or a snapshot is repeated.
- [x] Each payment gets the profile valid at payment time, and joins never add or remove payments.
- [x] A new field in the source does not stop the pipeline.
- [x] A full rebuild gives the same payments.
- [x] Counts match the simulator's manifest exactly for 30 days in dev.

Details: [Bronze and silver](lakehouse.md).

## Phase 3: features, rules and model

- [x] Every feature uses only data available before the payment it describes.
- [x] Streaming features equal the same features computed in batch, for a sample of days.
- [x] The model is tested on days after its training period.
- [x] It beats the rule baseline (52% precision, 56% recall), reported for each fraud pattern.
- [x] Every flagged payment has a score and at least one reason code.
- [x] Time from payment to score is measured with the simulator in live mode.
- [x] Every reason given is true for its payment.

Details: [Features, rules and model](fraud.md).

## Phase 4: AI summaries and gold

- [x] Only high-risk payments reach the language model, and the share is measured.
- [x] A failed or empty model answer never blocks an alert.
- [x] No name, phone or account number is sent to the model.
- [x] Summaries are checked against the alert's facts on a sample, with the error rate reported.
- [x] Gold totals reconcile with silver.

Details: [Alerts and gold](gold.md).

## Phase 5: Lakebase and review app

- [x] An analyst can block, clear or escalate an alert, and each decision is stored once.
- [x] Two analysts acting on the same alert cannot overwrite each other unnoticed.
- [x] A decision whose answer got lost can be sent again and is still stored once.
- [x] Decisions return to the lakehouse as labels, and the latest one counts.
- [x] Publishing alerts again never changes a status or a decision.
- [x] The app can read alerts and decide, and the database refuses it everything else.
- [x] Full UPI addresses never leave the lakehouse.
- [x] The app handles no alerts, a sleeping database, one that is switched off, and a lost connection.
- [x] The quota that the database and the app use is measured.

Details: [The review app](review-app.md).

## Phase 6: governance, delivery and monitoring

Masking

- [x] A user without access sees masked personal data in every table and view that holds it, and the
      same number of rows as everybody else.
- [x] That user cannot get around a mask: not with a filter, an older version, the raw files, an
      internal table, or by changing the mask.
- [x] A new column with personal data is found, and access stops until it is masked.
- [x] A mask is never stored as data, because the pipeline refuses to run without access.

Delivery

- [x] A change merged to `main` reaches dev, then prod, through GitHub only, and prod waits for an
      approval.
- [x] A failing test or validation blocks the deploy, and so does a failing check in dev.
- [x] Deploys run under an account of their own. Nobody else can deploy dev or prod by accident.
- [x] Prod runs from end to end: payments, scores, alerts, summaries, masks and the review queue.

Monitoring

- [x] The dashboard shows cost, pipeline health and data quality, and its numbers match the tables.
- [x] A failed run and a failed check are visible on it.

Details: [Who sees what](governance.md), [How a change gets to prod](delivery.md) and
[Monitoring](monitoring.md).

## Phase 7: Spark tuning

- [x] Each experiment changes one thing, runs at least three times and reports the median and spread.
- [x] Results are identical before and after each change.
- [x] Each speed-up is explained with evidence from the query plan or Spark UI.
- [x] Experiments that did not help are reported too.

Details: [Spark tuning](tuning.md).

## Phase 8: presentation

- [x] A new reader can set the project up from the README alone.
- [x] Every number in the README and resume bullets links to its source.
- [x] The diagram matches the deployed system.
- [x] The demo has been walked through on Databricks, as its page describes it.

Details: [how the setup was tried](setup.md#what-was-tried), and the [architecture page](architecture.md#tables),
which matches dev and prod. `tests/test_docs.py` checks names, links and sources on every push. The [demo](demo.md)
ran in the test target on 27 December 2026, and I corrected its page afterwards. There the review app was only used
over HTTP, and in a browser only in the local tests.

# ADR 8: GitHub deploys, with an account of its own

Status: accepted, December 2026

## Context

Until phase 6 every deploy came from a laptop, under a personal account. That account owned all jobs
and tables, so nobody else could deploy, and whatever was on the laptop could reach prod untested.

**Who deploys?** A personal account in GitHub would give every workflow all the rights of that person.

**How does GitHub sign in?**

| Option | Result |
|---|---|
| GitHub's own identity (OIDC), without a stored secret | Best, but Free Edition refuses it: the rule is created through the account-level API, which answers `Not Found` |
| A personal access token | Tied to a person, with all their rights |
| An OAuth secret of a service principal | Works. It expires and can be replaced, but it has to be stored |

**What does a tested change mean?** `bundle validate` finds a wrong setting, not a wrong result. Local
tests run on open-source Spark, not on Databricks.

## Decision

- **A service principal, `upi-sentinel-deploy`, deploys dev and prod and runs their jobs.** The bundle
  sets it as `run_as`. An app must run as the account that deploys it, so Databricks tooling refuses a
  deploy to dev or prod by anybody else.
- **One workflow for each change on `main`:** tests, then dev, then prod. Dev and prod use the same
  steps, from one file.
- **A deploy counts as good when the lakehouse has worked.** After deploying, the workflow loads a day
  of simulated payments, runs the pipeline and all its checks, masks new data and fills the review
  queue. If a check fails in dev, prod is not offered.
- **Prod waits for a person.** The approval is a rule of the GitHub environment `prod`, not a line in
  the code. The secret is stored in the two environments, which accept only the branch `main`.
- **Prod does not train a model.** It gets a copy of the champion that dev trained and tested, with its
  threshold and a note of where it came from.
- The `test` target stays a manual one, for edge cases that write broken data on purpose.

## Consequences

- The stored secret is the weakest point. Whoever has it can deploy both targets. If the workspace
  ever gets account-level access, OIDC should replace it.
- A deploy takes longer and uses quota, because it runs the whole lakehouse twice.
- Changes to documentation alone are not deployed.
- Going back to an earlier version means reverting the commit, which takes the same way.

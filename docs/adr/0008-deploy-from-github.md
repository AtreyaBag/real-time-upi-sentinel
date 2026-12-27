# ADR 8: GitHub deploys, with its own account

Status: accepted, December 2026

## Context

Until phase 6 I deployed from my laptop, under my own account. That account owned every job and table, so nobody
else could have deployed, and anything on my laptop could end up in prod untested.

**Who should deploy?** If GitHub used my account, every workflow would have all my rights.

**How does GitHub sign in?**

| Option | Result |
|---|---|
| GitHub's own identity (OIDC), no stored secret | The best one, but Free Edition refuses it. The rule is created through the account-level API, which answers `Not Found` |
| A personal access token | Tied to me, with all my rights |
| An OAuth secret of a service principal | Works. It expires and can be replaced, but it has to be stored |

**When is a change tested?** `bundle validate` finds a wrong setting but not a wrong result. And the local tests run
on open-source Spark, which isn't Databricks.

## Decision

- A service principal, `upi-sentinel-deploy`, deploys dev and prod and runs their jobs (`run_as` in the bundle). An
  app has to run as the account that deploys it, so the Databricks tooling refuses a deploy to dev or prod by
  anyone else, me included.
- Every change on `main` takes the same way: tests, dev, prod. Dev and prod share one workflow file.
- A deploy only counts when the lakehouse has actually worked. The workflow loads a day of simulated payments, runs
  the pipeline and all checks, masks new data and fills the review queue. If a check fails in dev, prod isn't even
  offered.
- Prod waits for my approval. That's a rule of the GitHub environment `prod` and not a line in the code. The secret
  is stored in the two environments, and both accept only the branch `main`.
- Prod doesn't train. It gets a copy of the champion from dev, with its threshold and a note of where it came from.
- I still deploy `test` by hand, because the edge cases there write broken data on purpose.

## Consequences

- The stored secret is the weakest point. Whoever has it can deploy both targets. If this workspace ever gets
  account-level access, OIDC should replace it.
- A deploy takes longer and uses quota, because the whole lakehouse runs twice.
- Changes to the docs alone aren't deployed.
- To go back to an earlier version I revert the commit, and it takes the same way as any other change.

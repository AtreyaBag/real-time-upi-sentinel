# From a change to prod

```mermaid
flowchart LR
  push[Push to main] --> test[Lint and tests] --> dev
  subgraph dev [Dev, by itself]
    direction TB
    d1[Validate] --> d2[Deploy] --> d3[Load a day of payments] --> d4[Refresh and check<br>the lakehouse] --> d5[Fill the review queue]
  end
  dev --> ok{Approval by<br>a person} --> prod[Prod, the same steps,<br>plus the model from dev]
```

Each step runs only if the one before it succeeded. Why it is built like this:
[ADR 8](adr/0008-deploy-from-github.md).

| What stops a change | Where |
|---|---|
| Lint, formatting or one of the local tests fails | Before anything is deployed |
| The bundle is not valid for the target | Before that target is deployed |
| The deploy would delete a schema, a volume or the pipeline | The deploy refuses |
| A row is missing, a figure is wrong, personal data is not masked | In dev, so prod is not offered |
| Nobody approves | Before prod |
| GitHub would let another branch than `main` deploy, or prod without a reviewer | Before that target is deployed |

## Results

The [first deploy](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51905476288) went
through on 26 December 2026:

| | Dev | Prod |
|---|---|---|
| Time | 17 minutes | 19 minutes |
| Resources created, changed, deleted | 2, 7, 0 | 16, 0, 0 |
| Payments, each stored once | 371,353 | 11,983 |
| Alerts, all sent to the review app | 3,000 | 75 |
| AI summaries for new alerts: accepted, rejected | 46, 5 | 53, 3 |
| Failed checks | 0 | 0 |

The [second one](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51926794254), on the
same day, loaded the same payments again. Neither target got a payment or an alert more, and nothing was
deleted or created. The [third one](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51942763138)
brought a dashboard that is easier to read, with the same result: all 57 checks passed in both.

Trying to get something past it:

| Attempt | What happened |
|---|---|
| A failing test | [Dev and prod were skipped](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51906586215) |
| A deploy from another branch than `main` | [GitHub refused it](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51908868408) before it could read the secret |
| A misspelled setting, an unknown variable | `bundle validate --strict` fails, and nothing is deployed (tried locally) |
| The owner creates a table in dev | `PERMISSION_DENIED` |
| Unmasked personal data in dev: with a temporary right, a table with an invented UPI address | [The deploy stopped in dev and prod was skipped](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51912348836). Analysts lost their access to dev until the table was gone |

## Good to know

- Dev and prod can be deployed only by the account `upi-sentinel-deploy`. For anybody else,
  `bundle validate`, `bundle deploy` and the other bundle commands stop with an error. Admins can still
  start a job there, from the Jobs page or with `databricks jobs run-now <job id>`. It then runs as the
  deploy account.
- Only one deploy uses Databricks at a time, because Free Edition runs one pipeline at a time.
- While prod waits for its approval, later deploys wait as well, and of those only the newest one runs.
  Reject prod in GitHub to let the next one through.
- The payments that are loaded are those of the day before, from the simulator. A second deploy on the
  same day adds nothing, because the simulator writes the same payments again and repeats are left out.
- Prod never trains. `promote_model` copies the champion of dev with its threshold, once for each
  version.
- The workflow switches the review database on, and off again if it was off before.

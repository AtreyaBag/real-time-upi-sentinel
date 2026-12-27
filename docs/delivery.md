# How a change gets to prod

```mermaid
flowchart LR
  push[Push to main] --> test[Lint and tests] --> dev
  subgraph dev [Dev, by itself]
    direction TB
    d1[Validate] --> d2[Deploy] --> d3[Load a day of payments] --> d4[Refresh and check<br>the lakehouse] --> d5[Fill the review queue]
  end
  dev --> ok{My approval} --> prod[Prod, the same steps,<br>plus the model from dev]
```

A step only runs if the one before it succeeded. [ADR 8](adr/0008-deploy-from-github.md) explains why I built it this
way.

| What stops a change | Where |
|---|---|
| Lint, formatting or one of the local tests fails | Before anything is deployed |
| The bundle is not valid for the target | Before that target is deployed |
| The deploy would delete a schema, a volume or the pipeline | The deploy refuses |
| A row is missing, a number is wrong, personal data isn't masked | In dev, so prod isn't even offered |
| I don't approve it | Before prod |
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

The [second one](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51926794254), on the same day,
loaded the same payments again. No target got an extra payment or alert, and nothing was created or deleted. The
[third one](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51942763138) brought a dashboard that
is easier to read, with the same result: all 57 checks passed in both.

I also tried to get bad changes past it:

| Attempt | What happened |
|---|---|
| A failing test | [Dev and prod were skipped](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51906586215) |
| A deploy from another branch than `main` | [GitHub refused it](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51908868408) before it could read the secret |
| A misspelled setting, an unknown variable | `bundle validate --strict` fails, and nothing is deployed (tried locally) |
| I create a table in dev with my own account | `PERMISSION_DENIED` |
| Unmasked personal data in dev: with a temporary right, a table with an invented UPI address | [The deploy stopped in dev and prod was skipped](https://github.com/AtreyaBag/real-time-upi-sentinel/actions/runs/51912348836). Analysts lost their access to dev until the table was gone |

## Good to know

- Only the account `upi-sentinel-deploy` can deploy dev and prod. For anybody else, `bundle validate`, `bundle deploy`
  and the other bundle commands stop with an error. Admins can still start a job there, on the Jobs page or with
  `databricks jobs run-now <job id>`, and it then runs as the deploy account.
- Free Edition runs one pipeline at a time, so only one deploy uses Databricks at a time.
- While prod waits for my approval, later deploys wait too, and only the newest of them runs. To let it through,
  reject prod in GitHub.
- Each deploy loads the simulated payments of the day before. If I deploy twice on the same day, the simulator writes
  the same payments again and they're left out as repeats.
- Prod never trains. `promote_model` copies the champion from dev with its threshold, once per version.
- The workflow switches the review database on. If it was off before, it's switched off again at the end.

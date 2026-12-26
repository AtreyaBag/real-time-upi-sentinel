# Setup

You need [uv](https://docs.astral.sh/uv/), the Databricks CLI (v1.0.0 or later) and a
[Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace.

## 1. Log in

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile upi-sentinel
```

This opens a browser and stores the OAuth login outside the repository.

## 2. Create the catalogs

The bundle creates schemas and volumes, but the catalogs must exist first. In the SQL editor:

```sql
CREATE CATALOG IF NOT EXISTS upi_sentinel_dev;
CREATE CATALOG IF NOT EXISTS upi_sentinel_test;
CREATE CATALOG IF NOT EXISTS upi_sentinel_prod;
```

## 3. Create the Lakebase project

The review app needs a Postgres database. Free Edition allows one Lakebase project, so all targets share
it, each with its own database.

```bash
databricks postgres create-project upi-sentinel -p upi-sentinel \
  --json '{"spec": {"display_name": "UPI Sentinel"}}'
databricks postgres list-roles projects/upi-sentinel/branches/production -p upi-sentinel
```

The bundle needs the full `name` of your own role from the second command, for the `test` target:

```bash
export BUNDLE_VAR_postgres_role=projects/upi-sentinel/branches/production/roles/<your role>
```

The first deploy of each target creates its app, and that fails while the database is switched off. An
app that was created this way cannot be repaired, only deleted and created again. So first run:

```bash
databricks postgres update-endpoint \
  projects/upi-sentinel/branches/production/endpoints/primary spec.disabled \
  --json '{"spec": {"disabled": false}}' -p upi-sentinel
```

The GitHub workflow does this by itself.

## 4. Create the accounts, groups and the tag

Free Edition has no account console, so this is done with the CLI, as a workspace admin.

| What | Name | Rights |
|---|---|---|
| Service principal | `upi-sentinel-deploy` | Workspace and SQL access, member of `upi_pii_readers` |
| Service principal | `upi-sentinel-no-access` | Workspace and SQL access, member of `upi_analysts` |
| Account group | `upi_pii_readers` | You and the deploy account |
| Account group | `upi_analysts` | People who may see masked data |
| Governed tag | `upi_pii` | Allowed values `address`, `number`, `name`, `text`, `location` |

- `databricks service-principals create --display-name <name>` creates an account.
- `databricks workspace-iam-v2 create-group-proxy` creates an account group. A workspace group does not
  work, because the masks can only ask about account groups.
- `databricks tag-policies create-tag-policy` creates the tag. The deploy account also needs the role
  `roles/tagPolicy.assigner` on it.
- You need the role `roles/servicePrincipal.user` on both service principals. Being an admin is not
  enough.

The deploy account also needs these rights:

```sql
GRANT ALL PRIVILEGES, MANAGE ON CATALOG upi_sentinel_dev TO `<application id of upi-sentinel-deploy>`;
GRANT ALL PRIVILEGES, MANAGE ON CATALOG upi_sentinel_prod TO `<application id of upi-sentinel-deploy>`;
```

It needs `CAN_MANAGE` on the Lakebase project, and a Postgres role with the id `upi-sentinel-deploy`
(`databricks postgres create-role`).

## 5. Try it in the test target

```bash
databricks bundle deploy -t test -p upi-sentinel
databricks bundle run simulate_payments -t test -p upi-sentinel --params start=2026-12-01,days=1
databricks bundle run refresh_lakehouse -t test -p upi-sentinel
databricks bundle run masking_test -t test -p upi-sentinel
databricks bundle run dashboard_test -t test -p upi-sentinel
```

The test target scores with the model of dev, so without one there are no scores or alerts yet.

## 6. Let GitHub deploy dev and prod

1. In the repository settings, create the environments `dev` and `prod`. Both accept only the branch
   `main`. Add yourself to `prod` as a required reviewer.
2. In Databricks, generate an OAuth secret for `upi-sentinel-deploy` with the scopes below. They can't
   be changed later: for another list, generate a new secret and delete the old one.
3. Store it in both environments as the secret `DATABRICKS_CLIENT_SECRET`.
4. Store the workspace address as the repository variable `DATABRICKS_HOST`.
5. Put the application id of your own deploy account in
   [`deploy-target.yml`](../.github/workflows/deploy-target.yml).

| Scope | Access | Used for |
|---|---|---|
| `apps` | Full access | The review app |
| `dashboards` | Full access | The monitoring dashboard |
| `jobs` | Full access | Creating and starting the jobs |
| `mlflow` | Full access | The experiment that holds the training runs |
| `pipelines` | Full access | The lakehouse pipeline |
| `postgres` | Full access | The review database, and switching it on and off |
| `sql` | Read | Finding the SQL warehouse by its name |
| `unity-catalog` | Full access | Schemas and the volume |
| `workspace` | Full access | Uploading the code and the state of the deploy |

The workflow asks for the same list, from [`databricks.cfg`](../.github/databricks.cfg). The scopes limit
what a stolen secret can do directly. They are no full protection, because whoever can start a job can
run code as the deploy account.

Every push to `main` is now deployed, see [delivery](delivery.md). Dev has no model at first. Train one
from the Jobs page (`upi-sentinel-train-model-dev`), and the next deploy brings it to prod.

GitHub could sign in without a stored secret, but the rule for that is created with an account-level
command, and Free Edition has no account-level API access.

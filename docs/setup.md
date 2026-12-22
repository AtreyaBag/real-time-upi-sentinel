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

## 3. Validate and deploy to dev

```bash
databricks bundle validate --strict -t dev -p upi-sentinel
databricks bundle deploy -t dev -p upi-sentinel
```

## 4. Check that `ai_query` works

```bash
databricks experimental aitools tools query --file probes/ai_query.sql -p upi-sentinel
```

## 5. Let CI validate the bundle (optional)

Validation logs in to the workspace, so the CI job is skipped until these are set on the GitHub
repository:

| Kind | Name | Value |
|---|---|---|
| Variable | `DATABRICKS_HOST` | Workspace URL |
| Secret | `DATABRICKS_CLIENT_ID` | Service principal application ID |
| Secret | `DATABRICKS_CLIENT_SECRET` | Service principal OAuth secret |

GitHub OIDC would avoid the stored secret, but its federation policy is created with an
account-level command, and Free Edition has no account-level API access.

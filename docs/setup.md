# Setup

How to get from an empty workspace to deploys from GitHub. You'll mostly be waiting for jobs. You need:

- a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace
- the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install), v1.0.0 or later (tested
  with v1.32.0)
- [uv](https://docs.astral.sh/uv/getting-started/installation/), [jq](https://jqlang.org/download/) and a
  copy of this repository

You don't need any of this to run the tests or the review app on your laptop, see the
[README](../README.md#try-it-on-your-laptop).

## 1. Log in

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile upi-sentinel
export DATABRICKS_CONFIG_PROFILE=upi-sentinel
```

This opens a browser, and the login is stored outside the repository. All commands below need the second line, so
repeat it when you open a new terminal.

## 2. Create the catalogs

The bundle creates the schemas and the volume, but not the catalogs. In the SQL editor:

```sql
CREATE CATALOG IF NOT EXISTS upi_sentinel_dev;
CREATE CATALOG IF NOT EXISTS upi_sentinel_test;
CREATE CATALOG IF NOT EXISTS upi_sentinel_prod;
```

## 3. Create the Lakebase project

The review app needs Postgres. Free Edition only allows one Lakebase project, so the targets share it and each gets
its own database.

```bash
databricks postgres create-project upi-sentinel \
  --json '{"spec": {"display_name": "UPI Sentinel"}}'
databricks postgres list-roles projects/upi-sentinel/branches/production -o json | jq -r '.[].name'
```

The second command prints the path of your own role, which the `test` target needs:

```bash
export BUNDLE_VAR_postgres_role=projects/upi-sentinel/branches/production/roles/<your role>
```

Careful here: the first deploy of each target creates its app, and that fails if the database is switched off. An app
that was created like this can't be repaired, you have to delete it and create it again. A new project is switched
on. If yours is older, run this first:

```bash
databricks postgres update-endpoint \
  projects/upi-sentinel/branches/production/endpoints/primary spec.disabled \
  --json '{"spec": {"disabled": false}}'
```

## 4. Create the accounts, groups and the tag

Free Edition has no account console, so all of this goes through the CLI. You need to be a workspace admin.

| What | Name | For |
|---|---|---|
| Service principal | `upi-sentinel-deploy` | Deploys dev and prod, and runs their jobs |
| Service principal | `upi-sentinel-no-access` | The masking test, which reads as an analyst |
| Account group | `upi_pii_readers` | You and the deploy account, who see real values |
| Account group | `upi_analysts` | People who see masked data |
| Governed tag | `upi_pii` | Says what kind of personal data a column holds |

First the two service principals, with access to the workspace and to SQL. Each has two ids, and you'll need both:

```bash
new_account() {
  databricks service-principals create --display-name "$1" --active -o json > "$1.json"
  databricks service-principals patch "$(jq -r .id "$1.json")" --json '{
    "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
    "Operations": [{"op": "add", "path": "entitlements",
      "value": [{"value": "workspace-access"}, {"value": "databricks-sql-access"}]}]}'
}
new_account upi-sentinel-deploy
new_account upi-sentinel-no-access
DEPLOY=$(jq -r .applicationId upi-sentinel-deploy.json)
NO_ACCESS=$(jq -r .applicationId upi-sentinel-no-access.json)
```

Then the groups. They have to be account groups, because masks can't check workspace groups:

```bash
new_group() {  # Name, then the numeric ids of its members
  group=$(databricks workspace-iam-v2 create-group-proxy --group-name "$1" -o json)
  shift
  for member in "$@"; do
    databricks workspace-iam-v2 create-direct-group-member-proxy \
      "groups/$(jq -r .group_id <<< "$group")" "$member"
  done
}
new_group upi_pii_readers "$(databricks current-user me -o json | jq -r .id)" \
  "$(jq -r .id upi-sentinel-deploy.json)"
new_group upi_analysts "$(jq -r .id upi-sentinel-no-access.json)"
```

Next the tag, plus three rights that you don't get by being an admin: the deploy account may assign the tag, and you
may run jobs as the two service principals.

```bash
TAG=$(databricks tag-policies create-tag-policy --json '{"tag_key": "upi_pii",
  "description": "Kind of personal data in the column",
  "values": [{"name": "address"}, {"name": "number"}, {"name": "name"},
             {"name": "text"}, {"name": "location"}]}' -o json | jq -r .id)
ACCOUNT=$(jq -r .account_id <<< "$group")
ME=$(databricks current-user me -o json | jq -r .userName)
RULES=/api/2.0/preview/accounts/access-control/rule-sets

add_rule() {  # What, role, who. The API replaces the whole list, so the old rules are sent again
  databricks api get "$RULES?name=accounts/$ACCOUNT/$1/ruleSets/default&etag=" |
    jq --arg role "$2" --arg who "$3" \
      '.grant_rules += [{role: $role, principals: [$who]}] | {name, rule_set: .}' > rules.json
  databricks api put "$RULES" --json @rules.json
}
add_rule "tagPolicies/$TAG" roles/tagPolicy.assigner "servicePrincipals/$DEPLOY"
add_rule "servicePrincipals/$DEPLOY" roles/servicePrincipal.user "users/$ME"
add_rule "servicePrincipals/$NO_ACCESS" roles/servicePrincipal.user "users/$ME"
rm rules.json upi-sentinel-*.json
```

Now the deploy account's rights on Lakebase:

```bash
databricks permissions update database-projects upi-sentinel --json '{"access_control_list": [
  {"service_principal_name": "'"$DEPLOY"'", "permission_level": "CAN_MANAGE"}]}'
databricks postgres create-role projects/upi-sentinel/branches/production \
  --role-id upi-sentinel-deploy --json '{"spec": {"identity_type": "SERVICE_PRINCIPAL",
    "postgres_role": "'"$DEPLOY"'", "auth_method": "LAKEBASE_OAUTH_V1"}}'
echo "$DEPLOY"
```

And on the catalogs. This is SQL again, with the id that the last command printed:

```sql
GRANT ALL PRIVILEGES, MANAGE ON CATALOG upi_sentinel_dev TO `<application id>`;
GRANT ALL PRIVILEGES, MANAGE ON CATALOG upi_sentinel_prod TO `<application id>`;
```

## 5. Try it in the test target

This is the one target that you deploy yourself. In a new catalog, the jobs up to the AI summaries took me 35 minutes.
Normally `test` scores with the model from dev. There isn't one yet, so the first line tells it to train and use its
own.

```bash
export BUNDLE_VAR_model=upi_sentinel_test.gold.fraud_model
databricks bundle deploy -t test
databricks bundle run simulate_payments -t test    # 30 days of payments
databricks bundle run refresh_lakehouse -t test    # everything but scores
databricks bundle run train_model -t test          # the model, then the scores and alerts
databricks bundle run refresh_lakehouse -t test    # up to 200 AI summaries, and the masks
databricks bundle run sync_review -t test          # alerts to the review app
databricks bundle run review -t test               # starts the app and prints its address
```

These two test the masks and the numbers on the dashboard:

```bash
databricks bundle run masking_test -t test
databricks bundle run dashboard_test -t test
```

A running app and an awake database both use quota, so switch them off when you're done:

```bash
databricks apps stop upi-sentinel-review-test
databricks postgres update-endpoint \
  projects/upi-sentinel/branches/production/endpoints/primary spec.disabled \
  --json '{"spec": {"disabled": true}}'
```

## 6. Let GitHub deploy dev and prod

Fork this repository and allow Actions in the fork. Then:

1. In the repository settings, create the environments `dev` and `prod`. Both accept only the branch
   `main`. Add yourself to `prod` as a required reviewer.
2. In Databricks, generate an OAuth secret for `upi-sentinel-deploy` with full access to the
   scopes below. You can't change them later. If you need others, generate a new secret and delete the old one.
3. Store it in both environments as the secret `DATABRICKS_CLIENT_SECRET`.
4. Store the workspace address as the repository variable `DATABRICKS_HOST`.
5. Put the application id of your own deploy account in
   [`deploy-target.yml`](../.github/workflows/deploy-target.yml), and push that to `main`.

| Scope | Used for |
|---|---|
| `apps` | The review app |
| `dashboards` | The monitoring dashboard |
| `jobs` | Creating and starting the jobs |
| `mlflow` | The experiment that holds the training runs |
| `pipelines` | The lakehouse pipeline |
| `postgres` | The review database, and switching it on and off |
| `sql` | Finding the SQL warehouse by its name |
| `unity-catalog` | Schemas and the volume |
| `workspace` | Uploading the code and the state of the deploy |

The workflow asks for the same list, from [`databricks.cfg`](../.github/databricks.cfg). The scopes limit what
somebody can do with a stolen secret, but only so far. Whoever can start a job can run code as the deploy account.

From now on every push to `main` is deployed, unless it only changes docs or benchmarks, see
[delivery](delivery.md). Prod gets its model from dev, but dev
doesn't have one yet. So **after the first deploy to dev and before you approve prod**, start these on the Jobs &
Pipelines page, one after the other:

1. `upi-sentinel-simulate-payments-dev`, with other parameters: `start` is the day 31 days ago, such as
   `2026-11-26`, and `days` is 30. The deploy itself only loaded yesterday.
2. The pipeline `upi-sentinel-lakehouse-dev`, with "Full refresh all". After a normal refresh that first
   day would have no history, and [the model would be worse](fraud.md#limits).
3. `upi-sentinel-train-model-dev`

Then approve prod.

It would be nicer if GitHub could sign in without a stored secret. The rule for that needs an account-level command,
and Free Edition has no account-level API access.

## What was tried

I ran the jobs from step 5 in a new, empty catalog on 27 December 2026, from a fresh copy of this repository. Every
step passed the first time, and in the end all 53 checks passed for 371,691 payments. Two things are different there.
The review app was left out, because Free Edition doesn't allow a fourth app. And the accounts in steps 3, 4 and 6 can
exist only once in a workspace, so I didn't create them again. For steps 3 and 4 the commands on this page ran against
a stand-in server and sent the same requests that had created the real ones.

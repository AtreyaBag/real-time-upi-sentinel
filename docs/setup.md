# Setup

From an empty workspace to deploys from GitHub. Most of the time goes into waiting for jobs.
You need:

- a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace
- the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install), v1.0.0 or later (tested
  with v1.32.0)
- [uv](https://docs.astral.sh/uv/getting-started/installation/), [jq](https://jqlang.org/download/) and a
  copy of this repository

To run only the tests or the review app on your computer, none of this is needed, see the
[README](../README.md#try-it-on-your-computer).

## 1. Log in

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile upi-sentinel
export DATABRICKS_CONFIG_PROFILE=upi-sentinel
```

This opens a browser and stores the login outside the repository. The commands below rely on the second
line, so repeat it in each new terminal.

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
databricks postgres create-project upi-sentinel \
  --json '{"spec": {"display_name": "UPI Sentinel"}}'
databricks postgres list-roles projects/upi-sentinel/branches/production -o json | jq -r '.[].name'
```

The second command prints the path of your own role. The `test` target needs it:

```bash
export BUNDLE_VAR_postgres_role=projects/upi-sentinel/branches/production/roles/<your role>
```

The first deploy of each target creates its app, and that fails while the database is switched off. An
app that was created this way cannot be repaired, only deleted and created again. A new project is
switched on. If yours is older, run this first:

```bash
databricks postgres update-endpoint \
  projects/upi-sentinel/branches/production/endpoints/primary spec.disabled \
  --json '{"spec": {"disabled": false}}'
```

## 4. Create the accounts, groups and the tag

Free Edition has no account console, so this is done with the CLI, as a workspace admin.

| What | Name | For |
|---|---|---|
| Service principal | `upi-sentinel-deploy` | Deploys dev and prod, and runs their jobs |
| Service principal | `upi-sentinel-no-access` | The masking test, which reads as an analyst |
| Account group | `upi_pii_readers` | You and the deploy account, who see real values |
| Account group | `upi_analysts` | People who see masked data |
| Governed tag | `upi_pii` | Says what kind of personal data a column holds |

The two service principals, with access to the workspace and to SQL. Each has two ids, and both are needed:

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

The groups. They must be account groups, because the masks cannot ask about workspace groups:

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

The tag, and three rights that being an admin does not include: the deploy account may assign the tag,
and you may run jobs as the two service principals.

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

The deploy account's rights on Lakebase:

```bash
databricks permissions update database-projects upi-sentinel --json '{"access_control_list": [
  {"service_principal_name": "'"$DEPLOY"'", "permission_level": "CAN_MANAGE"}]}'
databricks postgres create-role projects/upi-sentinel/branches/production \
  --role-id upi-sentinel-deploy --json '{"spec": {"identity_type": "SERVICE_PRINCIPAL",
    "postgres_role": "'"$DEPLOY"'", "auth_method": "LAKEBASE_OAUTH_V1"}}'
echo "$DEPLOY"
```

And on the catalogs, in the SQL editor, with the id that the last command printed:

```sql
GRANT ALL PRIVILEGES, MANAGE ON CATALOG upi_sentinel_dev TO `<application id>`;
GRANT ALL PRIVILEGES, MANAGE ON CATALOG upi_sentinel_prod TO `<application id>`;
```

## 5. Try it in the test target

You deploy this target yourself. The jobs up to the AI summaries took 35 minutes in a new catalog. The target
normally scores with the model of dev. There is none yet, so the first line makes it
train and use its own.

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

Two tests show that personal data is masked and that the dashboard is right:

```bash
databricks bundle run masking_test -t test
databricks bundle run dashboard_test -t test
```

A running app and an awake database use quota, so switch both off afterwards:

```bash
databricks apps stop upi-sentinel-review-test
databricks postgres update-endpoint \
  projects/upi-sentinel/branches/production/endpoints/primary spec.disabled \
  --json '{"spec": {"disabled": true}}'
```

## 6. Let GitHub deploy dev and prod

Fork this repository, and allow Actions in the fork.

1. In the repository settings, create the environments `dev` and `prod`. Both accept only the branch
   `main`. Add yourself to `prod` as a required reviewer.
2. In Databricks, generate an OAuth secret for `upi-sentinel-deploy` with full access to the
   scopes below. They can't be changed later: for another list, generate a new secret and delete the
   old one.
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

The workflow asks for the same list, from [`databricks.cfg`](../.github/databricks.cfg). The scopes limit
what a stolen secret can do directly. They are no full protection, because whoever can start a job can
run code as the deploy account.

Every push to `main` is now deployed, see [delivery](delivery.md). Prod gets its model from dev, and dev
has none at first. So **after the first deploy to dev, before you approve prod**, start these from the
Jobs & Pipelines page, one after the other:

1. `upi-sentinel-simulate-payments-dev`, with other parameters: `start` is the day 31 days ago, such as
   `2026-11-26`, and `days` is 30. The deploy itself has loaded only the day before it.
2. The pipeline `upi-sentinel-lakehouse-dev`, with "Full refresh all". A normal refresh would leave the first
   day without its history, and [the model would be worse](fraud.md#limits).
3. `upi-sentinel-train-model-dev`

Then approve prod.

GitHub could sign in without a stored secret, but the rule for that is created with an account-level
command, and Free Edition has no account-level API access.

## What was tried

On 27 December 2026 the jobs of step 5 ran in a new, empty catalog, from a fresh copy of this repository. The
review app was left out, because Free Edition allows no fourth app. Every step passed the first time, and at the
end all 53 checks had passed for 371,691 payments. The accounts of steps 3, 4 and 6 exist only once in a
workspace, so they were not made again. For steps 3 and 4 the commands on this page were run against a stand-in,
and sent the same requests that had created the real ones.

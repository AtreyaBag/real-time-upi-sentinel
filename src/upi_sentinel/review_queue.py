"""Move the analysts' decisions to the lakehouse, and alerts to the review app's database.

Decisions go to ``silver.decisions``, where the latest one for each payment becomes its label.
Alerts come from ``gold.alert_details``. Publishing them changes only what an alert says, never what
analysts decided. A run that finds nothing new changes nothing.
"""

import argparse
import time
from importlib.resources import files

import psycopg
from psycopg import sql
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Layout

CONTENT = [
    "txn_id",
    "event_ts",
    "severity",
    "risk_score",
    "amount",
    "txn_type",
    "txn_status",
    "payer",
    "payee",
    "payer_customer_id",
    "payee_id",
    "payee_category",
    "city",
    "facts",
    "description",
    "description_by",
    "likely_pattern",
    "model_version",
]
DECISIONS = (
    "decision_id STRING, txn_id STRING, version INT, decision STRING, note STRING, "
    "decided_by STRING, decided_at TIMESTAMP"
)


def masked(vpa: str) -> str:
    """The SQL that hides most of a UPI address: ``ravi.k@okbank`` becomes ``ra***@okbank``.

    A one-letter or two-letter name is hidden completely.
    """
    name = f"substring_index({vpa}, '@', 1)"
    shown = f"IF(length({name}) > 2, left({name}, 2), '')"
    return f"concat({shown}, '***@', substring_index({vpa}, '@', -1))"


def content(details: DataFrame) -> DataFrame:
    """What the app shows for each alert. ``content_key`` changes when any of it does."""
    rows = details.withColumns(
        {
            # As text with its offset, so that no time zone setting on the way can shift it
            "event_ts": F.date_format("event_ts", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"),
            "txn_status": F.col("status"),
            "payer": F.expr(masked("payer_vpa")),
            "payee": F.expr(masked("payee_vpa")),
            "payee_id": F.coalesce("payee_merchant_id", "payee_customer_id"),
        }
    ).select(CONTENT)
    return rows.withColumn("content_key", F.xxhash64(F.to_json(F.struct(*CONTENT))))


def connect(endpoint: str, database: str, wait: float = 60) -> psycopg.Connection:
    """Log in to Lakebase as whoever runs this.

    A database that is switched off is enabled first, and a sleeping one gets time to wake up.
    """
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.common.types.fieldmask import FieldMask
    from databricks.sdk.service.postgres import Endpoint, EndpointSpec, EndpointType

    client = WorkspaceClient()
    status = client.postgres.get_endpoint(endpoint).status
    if status.disabled:
        kind = EndpointType.ENDPOINT_TYPE_READ_WRITE  # Required, but not changed
        enabled = Endpoint(spec=EndpointSpec(endpoint_type=kind, disabled=False))
        client.postgres.update_endpoint(endpoint, enabled, FieldMask(["spec.disabled"])).wait()
    host = status.hosts.host
    user = client.current_user.me().user_name
    deadline = time.monotonic() + wait
    while True:
        token = client.postgres.generate_database_credential(endpoint=endpoint).token
        try:
            return psycopg.connect(
                host=host, dbname=database, user=user, password=token, sslmode="require"
            )
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def set_up(connection: psycopg.Connection, app_role: str = "") -> None:
    """Create the tables and rules. The app may read them and call ``decide``, and nothing else."""
    with connection.transaction():
        connection.execute(files(__package__).joinpath("review_queue.sql").read_text())
        if app_role:
            # Databricks lets an app create its own schemas, which this one has no use for
            connection.execute(
                sql.SQL("REVOKE CREATE ON DATABASE {} FROM {}").format(
                    sql.Identifier(connection.info.dbname), sql.Identifier(app_role)
                )
            )
            for grant in (
                "GRANT USAGE ON SCHEMA review TO {}",
                "GRANT SELECT ON review.alerts, review.decisions TO {}",
                "GRANT EXECUTE ON FUNCTION review.decide TO {}",
            ):
                connection.execute(sql.SQL(grant).format(sql.Identifier(app_role)))


def publish(rows: DataFrame, connection: psycopg.Connection) -> dict[str, int]:
    """Make the queue show exactly ``rows``, and leave every status and decision as it is.

    Only new and changed alerts are sent. An alert that no longer exists is removed, unless somebody
    has decided on it.
    """
    names = [*CONTENT, "content_key"]
    columns = sql.SQL(", ").join(map(sql.Identifier, names))
    changes = sql.SQL(", ").join(
        sql.SQL("{0} = excluded.{0}").format(sql.Identifier(n)) for n in names[1:]
    )
    with connection.transaction():
        # Two runs at the same time would undo each other's work
        connection.execute("SELECT pg_advisory_xact_lock(hashtext('review.publish'))")
        known = dict(connection.execute("SELECT txn_id, content_key FROM review.alerts").fetchall())
        keys = {r.txn_id: r.content_key for r in rows.select("txn_id", "content_key").collect()}
        to_send = [name for name, key in keys.items() if known.get(name) != key]
        gone = [name for name in known if name not in keys]
        if to_send:
            wanted = rows.sparkSession.createDataFrame([(n,) for n in to_send], "txn_id STRING")
            connection.execute(
                "CREATE TEMP TABLE incoming (LIKE review.alerts INCLUDING DEFAULTS) ON COMMIT DROP"
            )
            copy = sql.SQL("COPY incoming ({}) FROM STDIN").format(columns)
            with connection.cursor().copy(copy) as stream:
                for row in rows.join(wanted, "txn_id").select(names).toLocalIterator():
                    stream.write_row(tuple(row))
            connection.execute(
                sql.SQL(
                    "INSERT INTO review.alerts ({0}) SELECT {0} FROM incoming "
                    "ON CONFLICT (txn_id) DO UPDATE SET {1}, published_at = now()"
                ).format(columns, changes)
            )
        removed = connection.execute(
            "DELETE FROM review.alerts WHERE version = 0 AND txn_id = ANY(%s)", (gone,)
        ).rowcount
    added = sum(name not in known for name in to_send)
    return {
        "new": added,
        "changed": len(to_send) - added,
        "removed": removed,
        "kept because of a decision": len(gone) - removed,
    }


def prepare(spark: SparkSession, layout: Layout) -> None:
    """The table of decisions, the labels made from them, and how good the alerts proved to be.

    The latest decision counts. While an alert is escalated nobody has settled it, so it has no
    label.
    """
    decisions = layout.table("silver", "decisions")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {decisions} ({DECISIONS})")
    spark.sql(f"""
        CREATE OR REPLACE VIEW {layout.table("silver", "analyst_labels")} AS
        SELECT txn_id, latest.decision = 'BLOCK' AS is_fraud, latest.decided_by, latest.decided_at
        FROM (
          SELECT txn_id, max_by(struct(decision, decided_by, decided_at), version) AS latest
          FROM {decisions} GROUP BY txn_id)
        WHERE latest.decision IN ('BLOCK', 'CLEAR')""")
    spark.sql(f"""
        CREATE OR REPLACE VIEW {layout.table("gold", "review_results")} AS
        SELECT a.severity, coalesce(a.likely_pattern, 'none') AS likely_pattern,
               count(*) AS alerts, count(l.is_fraud) AS reviewed,
               count_if(l.is_fraud) AS confirmed_fraud,
               avg(int(l.is_fraud)) AS confirmed_share
        FROM {layout.table("gold", "alert_details")} a
        LEFT JOIN {layout.table("silver", "analyst_labels")} l USING (txn_id)
        GROUP BY ALL""")


def collect(spark: SparkSession, layout: Layout, connection: psycopg.Connection) -> int:
    """Copy decisions that the lakehouse does not have yet. Returns how many.

    All of them are read each time. People decide slowly, so there are few, and a filter on time or
    on a sequence could miss a decision that was committed late.
    """
    with connection.transaction():
        found = connection.execute(
            "SELECT decision_id::text, txn_id, version, decision, note, decided_by, decided_at "
            "FROM review.decisions"
        ).fetchall()
    if not found:
        return 0
    spark.createDataFrame(found, DECISIONS).createOrReplaceTempView("found_decisions")
    target = layout.table("silver", "decisions")
    before = spark.table(target).count()
    new = spark.sql(f"SELECT * FROM found_decisions LEFT ANTI JOIN {target} USING (decision_id)")
    new.write.mode("append").saveAsTable(target)
    return spark.table(target).count() - before


def problems(spark: SparkSession, layout: Layout, connection: psycopg.Connection) -> list[str]:
    """What does not add up between the queue and the lakehouse, after a run."""
    found = []
    ids = "SELECT decision_id::text FROM review.decisions"
    stored = {name for (name,) in connection.execute(ids).fetchall()}
    rows = spark.table(layout.table("silver", "decisions")).select("decision_id").collect()
    copied = [row.decision_id for row in rows]
    # An analyst may have decided since the copy was made, so a newer decision is no problem
    if len(copied) != len(set(copied)):
        found.append("a decision was copied twice")
    if set(copied) - stored:
        found.append("the lakehouse has decisions that the queue does not")
    wrong = connection.execute("""
        SELECT count(*) FROM review.alerts a LEFT JOIN LATERAL (
          SELECT count(*) AS n, max(version) AS last,
                 (array_agg(decision ORDER BY version DESC))[1] AS decision
          FROM review.decisions d WHERE d.txn_id = a.txn_id) d ON true
        WHERE (a.version, a.version) <> (d.n, coalesce(d.last, 0))
           OR a.status <> CASE d.decision WHEN 'BLOCK' THEN 'BLOCKED' WHEN 'CLEAR' THEN 'CLEARED'
                WHEN 'ESCALATE' THEN 'ESCALATED' ELSE 'OPEN' END""").fetchone()[0]
    if wrong:
        found.append(f"{wrong} alerts have a status that their decisions do not explain")
    return found


def app_role(name: str) -> str:
    """The database role of the app, which is the id of its service principal."""
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient().apps.get(name).service_principal_client_id


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="sync_review", description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--endpoint", required=True, help="projects/.../branches/.../endpoints/...")
    parser.add_argument("--database", required=True)
    parser.add_argument("--app", required=True, help="the app that may read alerts and decide")
    args = parser.parse_args(argv)
    layout = Layout(args.catalog)
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    details = layout.table("gold", "alert_details")
    if not spark.catalog.tableExists(details):
        print("SKIP  there are no alerts yet, because no model has been trained")
        return
    prepare(spark, layout)
    with connect(args.endpoint, args.database) as connection:
        set_up(connection, app_role(args.app))
        print(f"INFO  {collect(spark, layout, connection)} new decisions copied to the lakehouse")
        print(f"INFO  alerts published: {publish(content(spark.table(details)), connection)}")
        if found := problems(spark, layout, connection):
            raise SystemExit(f"FAIL  {'; '.join(found)}")
    print("PASS  the queue and the lakehouse agree")

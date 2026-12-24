"""Everything the review app asks of its database.

The connection may be asleep or lost at any moment, so each action is retried for a while. That is
safe for decisions too: the browser gives each one an id, and the database stores an id only once.
"""

import os
import time
from collections.abc import Callable
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout

PAGE = 50
RETRY_FOR = float(os.getenv("DB_RETRY_SECONDS", "20"))

LISTED = "txn_id, event_ts, severity, risk_score, amount, payee_category, description, "
LISTED += "likely_pattern, status, version"
SHOWN = LISTED + ", txn_type, txn_status, payer, payee, payer_customer_id, payee_id, city, facts, "
SHOWN += "description_by, model_version, published_at"

# The sync_review job creates the tables and gives the app access to them
NOT_READY = (
    psycopg.errors.InvalidSchemaName,
    psycopg.errors.UndefinedTable,
    psycopg.errors.UndefinedFunction,
    psycopg.errors.InsufficientPrivilege,
)
# Notice a dead network within seconds instead of waiting for an answer that never comes
CONNECTION = {
    "connect_timeout": 10,
    "keepalives_idle": 5,
    "keepalives_interval": 2,
    "keepalives_count": 3,
    "tcp_user_timeout": 10_000,
}


class Unavailable(Exception):
    """The database did not answer in time. Nothing is known to be stored."""


class SwitchedOff(Exception):
    """The database refuses connections until somebody with the right to do so enables it.

    The app does not have that right. It would need to manage the whole Lakebase project.
    """


class NotReady(Exception):
    """The database answers, but no alerts were ever published to it."""


class Rejected(Exception):
    """The database refused a decision. ``outcome`` says why."""

    def __init__(self, outcome: str) -> None:
        super().__init__(outcome)
        self.outcome = outcome


def lakebase_token() -> str:
    """A password for one new connection."""
    from databricks.sdk import WorkspaceClient

    endpoint = os.environ["LAKEBASE_ENDPOINT"]
    return WorkspaceClient().postgres.generate_database_credential(endpoint=endpoint).token


class Store:
    def __init__(
        self,
        conninfo: str = "",
        password: Callable[[], str] | None = None,
        retry_for: float = RETRY_FOR,
    ) -> None:
        store = self

        class Connection(psycopg.Connection):
            @classmethod
            def connect(cls, conninfo: str = "", **kwargs: Any) -> "Connection":
                try:
                    if password:  # Tokens expire after an hour, so each connection gets its own
                        kwargs["password"] = password()
                    connection = super().connect(conninfo, **kwargs)
                except psycopg.OperationalError as error:
                    # The pool connects in the background and does not pass this message on
                    store.switched_off = "endpoint has been disabled" in str(error)
                    raise
                store.switched_off = False
                return connection

        self.switched_off = False
        self.retry_for = retry_for
        # No connection is kept while nobody uses the app, so the database can go to sleep
        self.pool = ConnectionPool(
            conninfo,
            connection_class=Connection,
            kwargs={"row_factory": dict_row, **CONNECTION},
            check=ConnectionPool.check_connection,
            min_size=0,
            max_size=5,
            max_idle=60,
            max_lifetime=1800,
            timeout=min(3, retry_for),
            reconnect_timeout=5,
            open=False,
        )

    def open(self) -> None:
        self.pool.open(wait=False)  # The app starts even if the database is down

    def close(self) -> None:
        self.pool.close()

    def _run(self, action: Callable[[psycopg.Connection], Any]) -> Any:
        deadline = time.monotonic() + self.retry_for
        pause = 0.2
        while True:
            try:
                with self.pool.connection() as connection:
                    return action(connection)
            except NOT_READY as error:
                raise NotReady from error
            except (psycopg.OperationalError, PoolTimeout) as error:
                if self.switched_off:  # Waiting does not help
                    raise SwitchedOff from error
                if time.monotonic() + pause > deadline:
                    raise Unavailable from error
                time.sleep(pause)
                pause = min(pause * 2, 3)

    def summary(self) -> dict:
        def action(connection):
            counts = connection.execute(
                "SELECT status, severity, count(*) AS n FROM review.alerts GROUP BY 1, 2"
            ).fetchall()
            last = connection.execute(
                "SELECT max(published_at) AS published_at FROM review.alerts"
            ).fetchone()
            return {"counts": counts, **last}

        return self._run(action)

    def alerts(
        self, status: str, severity: str = "", pattern: str = "", after: tuple | None = None
    ) -> list[dict]:
        """One page of the queue, riskiest first. ``after`` is the score and id of the last row."""
        where, values = ["status = %s"], [status]
        if severity:
            where.append("severity = %s")
            values.append(severity)
        if pattern:
            where.append("likely_pattern = %s")
            values.append(pattern)
        if after:
            where.append("(risk_score < %s OR (risk_score = %s AND txn_id > %s))")
            values += [after[0], after[0], after[1]]
        query = f"""SELECT {LISTED} FROM review.alerts WHERE {" AND ".join(where)}
                    ORDER BY risk_score DESC, txn_id LIMIT {PAGE}"""
        return self._run(lambda connection: connection.execute(query, values).fetchall())

    def alert(self, txn_id: str) -> dict | None:
        """One alert with its past decisions, and the same payer's other alerts."""

        def action(connection):
            found = connection.execute(
                f"SELECT {SHOWN} FROM review.alerts WHERE txn_id = %s", (txn_id,)
            ).fetchone()
            if found is None:
                return None
            found["decisions"] = connection.execute(
                """SELECT version, decision, note, decided_by, decided_at FROM review.decisions
                   WHERE txn_id = %s ORDER BY version DESC""",
                (txn_id,),
            ).fetchall()
            found["same_payer"] = connection.execute(
                """SELECT txn_id, event_ts, amount, status FROM review.alerts
                   WHERE payer_customer_id = %s AND txn_id <> %s
                   ORDER BY event_ts DESC LIMIT 10""",
                (found["payer_customer_id"], txn_id),
            ).fetchall()
            return found

        return self._run(action)

    def decide(
        self, decision_id: str, txn_id: str, version: int, decision: str, note: str, analyst: str
    ) -> None:
        """Store a decision, or raise ``Rejected`` with the reason."""

        def action(connection):
            return connection.execute(
                "SELECT review.decide(%s, %s, %s, %s, %s, %s) AS outcome",
                (decision_id, txn_id, version, decision, note, analyst),
            ).fetchone()["outcome"]

        outcome = self._run(action)
        if outcome != "STORED":
            raise Rejected(outcome)

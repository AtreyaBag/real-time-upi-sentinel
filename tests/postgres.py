"""A real Postgres for the tests, plus a proxy that can break the connection when I want it to."""

import os
import shutil
import socket
import subprocess
import tempfile
import threading
from contextlib import suppress
from pathlib import Path

from psycopg.pq import PGconn, Ping


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    """A throwaway cluster. ``stop`` and ``start`` stand in for a database that sleeps."""

    def __init__(self) -> None:
        found = sorted(Path("/usr/lib/postgresql").glob("*/bin/pg_ctl"))
        pg_ctl = shutil.which("pg_ctl") or (str(found[-1]) if found else None)
        if not pg_ctl:
            raise RuntimeError("These tests need Postgres 16 or later, see docs/setup.md")
        self.bin = Path(pg_ctl).parent
        self.port = free_port()
        self.home = Path(tempfile.mkdtemp(prefix="review-db-"))
        self.user = None
        if os.getuid() == 0:  # Postgres refuses to run as root
            self.user = "postgres"
            shutil.chown(self.home, self.user)
        self._run("initdb", "-U", "owner", "-A", "trust", "-E", "UTF8", "--no-sync")
        self.start()

    def _run(self, program: str, *args: str) -> None:
        command = [str(self.bin / program), "-D", str(self.home / "data"), *args]
        subprocess.run(
            command, user=self.user, cwd=self.home, check=True, stdout=subprocess.DEVNULL
        )

    def start(self) -> None:
        options = f"-p {self.port} -k {self.home} -c listen_addresses=127.0.0.1 -c fsync=off"
        self._run("pg_ctl", "-w", "-l", str(self.home / "log"), "-o", options, "start")

    def running(self) -> bool:
        return PGconn.ping(self.conninfo().encode()) == Ping.OK

    def stop(self) -> None:
        self._run("pg_ctl", "-w", "-m", "immediate", "stop")

    def remove(self) -> None:
        self.stop()
        shutil.rmtree(self.home)

    def conninfo(self, user: str = "owner", database: str = "postgres", port: int = 0) -> str:
        return f"host=127.0.0.1 port={port or self.port} user={user} dbname={database}"


class Proxy:
    """Passes everything on, until told to lose the answer to one statement."""

    def __init__(self, target: int) -> None:
        self.target = target
        self.lose_answer_to: bytes | None = None
        self.lost = 0
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            server = socket.create_connection(("127.0.0.1", self.target))
            losing = threading.Event()
            for args in ((client, server, losing, True), (server, client, losing, False)):
                threading.Thread(target=self._pass_on, args=args, daemon=True).start()

    def _pass_on(self, source, sink, losing, from_client) -> None:
        try:
            while data := source.recv(65536):
                if from_client and self.lose_answer_to and self.lose_answer_to in data:
                    self.lose_answer_to = None
                    losing.set()
                elif not from_client and losing.is_set():
                    self.lost += 1  # The database did the work, but the answer gets lost
                    break
                sink.sendall(data)
        except OSError:
            pass
        for s in (source, sink):
            with suppress(OSError):
                s.shutdown(socket.SHUT_RDWR)

    def close(self) -> None:
        self.listener.close()


def add_alerts(queue, *names, **changes):
    values = {
        "event_ts": "2026-12-20T10:00:00Z",
        "severity": "HIGH",
        "risk_score": 0.95,
        "amount": "48900.50",
        "payer": "ra***@okbank",
        "payee": "sh***@okbank",
        "payer_customer_id": "C1",
        "facts": ["The payer sent Rs 48,900", "The payer had not used this device"],
        "description": "A payment from a new device.",
        "description_by": "AI",
        "likely_pattern": "device_swap",
        "content_key": 1,
    } | changes
    columns = ", ".join(["txn_id", *values])
    marks = ", ".join(["%s"] * (len(values) + 1))
    for name in names:
        queue.execute(
            f"INSERT INTO review.alerts ({columns}) VALUES ({marks})", [name, *values.values()]
        )

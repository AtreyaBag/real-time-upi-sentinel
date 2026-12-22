"""Command line entry point, used both locally and by the Databricks job."""

import argparse
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from ..config import Layout
from .delivery import Window, run
from .world import Config, World


def _utc(text: str) -> datetime:
    ts = datetime.fromisoformat(text)
    return ts if ts.tzinfo else ts.replace(tzinfo=UTC)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="simulate", description=__doc__)
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("--output", type=Path, help="local folder to write to")
    where.add_argument("--catalog", help="write to this catalog's landing volume")
    when = parser.add_mutually_exclusive_group(required=True)
    when.add_argument("--start", type=_utc, help="first moment to simulate, UTC by default")
    when.add_argument("--live-minutes", type=float, help="simulate from now on, in real time")
    parser.add_argument("--days", type=float, default=1, help="length of the window from --start")
    parser.add_argument("--file-seconds", type=int, help="default: 3600, or 10 when live")
    parser.add_argument("--new-field-from", type=_utc, help="add app_version from this moment")
    parser.add_argument("--customers", type=int, default=Config.customers)
    parser.add_argument("--merchants", type=int, default=Config.merchants)
    parser.add_argument("--seed", type=int, default=Config.seed)
    return parser


def main(argv: list[str] | None = None) -> None:
    args = _parser().parse_args(argv)
    live = args.live_minutes is not None
    start = datetime.now(UTC).replace(microsecond=0) if live else args.start
    length = timedelta(minutes=args.live_minutes) if live else timedelta(days=args.days)
    manifest = run(
        World(Config(args.seed, args.customers, args.merchants)),
        Window(start, start + length),
        args.output or Path(Layout(args.catalog).landing_path),
        file_seconds=args.file_seconds or (10 if live else 3600),
        new_field_from=args.new_field_from,
        live=live,
    )
    print(json.dumps(manifest, indent=2))

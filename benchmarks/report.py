"""Writes the measured numbers into docs/tuning.md, so I don't have to copy them by hand.

Usage: report.py. Replaces what stands between ``<!-- name -->`` and ``<!-- end -->``.
"""

import json
import re
from pathlib import Path

RESULTS = Path(__file__).parent / "results"
PAGE = Path(__file__).parent.parent / "docs" / "tuning.md"


def spill(result: dict) -> str:
    total = sum(stage["spill_mb"] for stage in result["stages"])
    return f"{total / 1000:.1f} GB" if total >= 50 else "none"


def shuffled(result: dict) -> str:
    return f"{sum(stage['shuffle_write_mb'] for stage in result['stages']) / 1000:.1f} GB"


def longest(result: dict) -> str:
    """The longest and the usual task of the stage that works on the shuffled data."""
    stage = max(result["stages"], key=lambda stage: stage["shuffle_read_mb"])
    return f"{stage['longest_task']:.1f} s, usual {stage['median_task']:.1f} s"


def read(result: dict) -> str:
    return f"{result['read']['files']:,}"


def megabytes(result: dict) -> str:
    return f"{result['read']['bytes'] / 1e6:,.0f} MB"


# The columns that explain each experiment, after the time
COLUMNS = {
    "skew": {
        "Longest task after the shuffle": longest,
        "Sent between tasks": shuffled,
        "Spilled to disk": spill,
    },
    "joins": {"Sent between tasks": shuffled, "Spilled to disk": spill},
    "partitions": {"Longest task after the shuffle": longest, "Spilled to disk": spill},
    "partitions_small": {"Longest task after the shuffle": longest},
    "files": {"Files read": read, "Size of these files": megabytes},
    "layout": {"Files read": read, "Size of these files": megabytes},
    "functions": {},
}


def table(report: dict) -> str:
    columns = COLUMNS[report["experiment"]]
    first = {}
    for result in report["variants"]:
        first.setdefault(result["group"], result["median"])
    lines = [
        "| " + " | ".join(["Variant", "Median", "Range", "Against the first", *columns]) + " |",
        "|---" * (4 + len(columns)) + "|",
    ]
    for result in report["variants"]:
        cells = [
            result["variant"],
            f"{result['median']:.1f} s",
            f"{result['fastest']:.1f} to {result['slowest']:.1f} s",
            f"{first[result['group']] / result['median']:.1f}x",
            *(column(result) for column in columns.values()),
        ]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def tables(known: dict) -> str:
    lines = ["| Table | Files | Size | Time to write |", "|---|---|---|---|"]
    for name, entry in known.items():
        size, seconds = f"{entry['mb']:,} MB", f"{entry['seconds']:.0f} s"
        lines.append(f"| `{name}` | {entry['files']:,} | {size} | {seconds} |")
    return "\n".join(lines)


def fill(page: str, results: Path) -> str:
    parts = {"tables": tables(json.loads((results / "tables.json").read_text()))}
    for name in COLUMNS:
        parts[name] = table(json.loads((results / f"{name}.json").read_text()))
    for name, text in parts.items():
        block = re.compile(rf"(<!-- {name} -->\n).*?(<!-- end -->)", re.DOTALL)
        page, found = block.subn(lambda match, text=text: f"{match[1]}{text}\n{match[2]}", page)
        if found != 1:
            raise ValueError(f"{PAGE.name} needs one place for {name}, and has {found}")
    return page


if __name__ == "__main__":
    PAGE.write_text(fill(PAGE.read_text(), RESULTS))

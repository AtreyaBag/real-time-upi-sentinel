"""Checks that names, commands and links in the docs still match what is deployed."""

import re
from pathlib import Path

import pytest
import yaml

from upi_sentinel import feeds, governance, monitoring
from upi_sentinel.training import MODEL_FEATURES

ROOT = Path(__file__).parents[1]
DOCS = [ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.md"))]
README = (ROOT / "README.md").read_text()
ARCHITECTURE = (ROOT / "docs" / "architecture.md").read_text()
SCHEMA = r"\b(bronze|silver|gold|ops)\.([a-z_0-9]+)"


def deployed(target: str) -> dict[str, set[str]]:
    """Kind to names of everything that the bundle creates in one target."""
    found: dict[str, set[str]] = {}
    for file in (ROOT / "resources").glob("*.yml"):
        content = yaml.safe_load(file.read_text())
        extra = content.get("targets", {}).get(target, {})
        for part in (content, extra):
            for kind, resources in part.get("resources", {}).items():
                found.setdefault(kind, set()).update(resources)
    return found


def tables_in_code() -> set[tuple[str, str]]:
    names = {feed.name for feed in feeds.FEEDS}
    found = {("bronze", name) for name in names}
    found |= {("silver", table) for name in names for table in (name, f"{name}_quarantine")}
    found |= {("ops", view) for view in monitoring.VIEWS}
    for file in [*(ROOT / "pipelines").glob("*.py"), *(ROOT / "src/upi_sentinel").glob("*.py")]:
        # Not reached here: names in variables, which the lines above cover
        found |= set(re.findall(r'table\(\s*"(\w+)", "(\w+)"\s*\)', file.read_text()))
    found.add(("ops", governance.checks.RESULTS))
    return found - {("gold", "fraud_model")}


def section(text: str, heading: str) -> str:
    return re.split(r"\n#+ ", text.split(heading, 1)[1], maxsplit=1)[0]


def rows(table: str) -> list[list[str]]:
    lines = [line for line in table.splitlines() if line.startswith("|")]
    return [[cell.strip() for cell in line.strip("|").split("|")] for line in lines[2:]]


def test_the_architecture_page_lists_every_resource_and_no_other():
    listed = {
        name
        for cells in rows(section(ARCHITECTURE, "## What is deployed"))
        for name in re.findall(r"`(\w+)`", cells[1])
    }
    only_test = set(re.findall(r"`(\w+)`", ARCHITECTURE.split("Only in `test`:")[1].split(".")[0]))
    dev, test, prod = (set().union(*deployed(t).values()) for t in ("dev", "test", "prod"))
    assert listed == prod
    assert listed - dev == {"promote_model"}
    assert only_test == test - dev


def test_the_architecture_page_lists_every_table_and_no_other():
    listed = {
        (cells[0].strip("`"), name)
        for cells in rows(section(ARCHITECTURE, "### Tables"))
        for name in re.findall(r"`(\w+)`", " ".join(cells[1:]))
    }
    assert listed - {("gold", "fraud_model")} == tables_in_code()


def test_the_diagram_names_only_what_is_deployed():
    diagram = README.split("```mermaid")[1].split("```")[0]
    tables = set(re.findall(SCHEMA, diagram))
    assert tables - {("bronze", "landing"), ("gold", "fraud_model")} <= tables_in_code()
    named = {"simulate_payments", "train_model", "sync_review", "lakehouse", "monitoring"}
    named |= {"review", "review_queue", "landing", "fraud_model"}
    assert named <= set().union(*deployed("dev").values())
    assert all(re.search(rf"\b{name}\b", diagram) for name in named)


def test_the_number_of_features_is_right():
    assert f"{len(MODEL_FEATURES)} features" in " ".join(ARCHITECTURE.split())


@pytest.mark.parametrize("doc", DOCS, ids=lambda doc: doc.name)
def test_commands_name_things_that_exist(doc):
    text = doc.read_text().replace("\\\n", " ")
    for name, target in re.findall(r"bundle run (\w+)[^\n`]*? -t (\w+)", text):
        resources = deployed(target)
        assert name in resources["jobs"] | resources["pipelines"] | resources["apps"]


def anchors(doc: Path) -> set[str]:
    headings = re.findall(r"^#+ (.+)$", re.sub(r"```.*?```", "", doc.read_text(), flags=re.S), re.M)
    return {re.sub(r"[^\w\- ]", "", h.lower()).replace(" ", "-") for h in headings}


@pytest.mark.parametrize("doc", DOCS, ids=lambda doc: doc.name)
def test_links_lead_somewhere(doc):
    for link in re.findall(r"\]\(([^)\s]+)\)", doc.read_text()):
        if link.startswith("http"):
            continue
        path, _, anchor = link.partition("#")
        target = (doc.parent / path).resolve() if path else doc
        assert target.exists(), link
        assert not anchor or anchor in anchors(target), link


def test_every_result_in_the_readme_has_a_source():
    tables = section(README, "## How well does it work?").split("\n\n")
    results = [cells for table in tables for cells in rows(table)]
    assert len(results) >= 12
    assert all(cells[-1].startswith("[") for cells in results)

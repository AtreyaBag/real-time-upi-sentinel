"""Checks on the bundle files that need no workspace login."""

from pathlib import Path

import yaml

from upi_sentinel.config import Layout

ROOT = Path(__file__).parents[1]
BUNDLE = yaml.safe_load((ROOT / "databricks.yml").read_text())
STORAGE = yaml.safe_load((ROOT / "resources" / "storage.yml").read_text())["resources"]


def test_every_target_uses_its_own_catalog():
    catalogs = {name: t["variables"]["catalog"] for name, t in BUNDLE["targets"].items()}
    assert set(catalogs) == {"dev", "test", "prod"}
    assert len(set(catalogs.values())) == 3


def test_app_names_are_short_enough_for_databricks():
    app = yaml.safe_load((ROOT / "resources" / "review.app.yml").read_text())["resources"]["apps"]
    for target in BUNDLE["targets"]:
        assert len(app["review"]["name"].replace("${bundle.target}", target)) <= 30


def test_no_workspace_url_is_committed():
    assert all("host" not in t.get("workspace", {}) for t in BUNDLE["targets"].values())


def test_landing_path_in_code_matches_the_deployed_volume():
    volume = STORAGE["volumes"]["landing"]
    expected = f"/Volumes/cat/{STORAGE['schemas']['bronze']['name']}/{volume['name']}"
    assert Layout("cat").landing_path == expected

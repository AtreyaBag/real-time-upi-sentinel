"""The order of a deploy. What GitHub does with it is described in docs/delivery.md."""

from pathlib import Path

import yaml

FOLDER = Path(__file__).parents[1] / ".github" / "workflows"
# YAML reads the key `on` as true
CI, DEPLOY, TARGET = (
    yaml.safe_load((FOLDER / name).read_text())
    for name in ("ci.yml", "deploy.yml", "deploy-target.yml")
)
STEPS = TARGET["jobs"]["deploy"]["steps"]


def position(text):
    [found] = [i for i, step in enumerate(STEPS) if text in step.get("run", "")]
    return found


def test_only_main_is_deployed_and_only_after_the_tests():
    assert DEPLOY[True]["push"]["branches"] == ["main"]
    jobs = DEPLOY["jobs"]
    assert jobs["test"]["uses"].endswith("ci.yml")
    assert (jobs["dev"]["needs"], jobs["prod"]["needs"]) == ("test", "dev")
    # A condition such as always() would let a job start after a failure
    assert not any("if" in job for job in jobs.values())


def test_each_target_has_its_own_environment():
    """The approval for prod is a rule of the GitHub environment with that name."""
    assert TARGET["jobs"]["deploy"]["environment"] == "${{ inputs.target }}"
    assert [DEPLOY["jobs"][t]["with"]["target"] for t in ("dev", "prod")] == ["dev", "prod"]


def test_steps_come_in_a_safe_order():
    order = [
        position("required_reviewers"),
        position("bundle validate"),
        position('"disabled": false'),  # An app made while the database is off stays broken
        position("bundle deploy"),
        position("promote_model"),
        position("simulate_payments"),
        position("refresh_lakehouse"),
        position("sync_review"),
        position('"disabled": true'),
    ]
    assert order == sorted(order)


def test_a_failed_step_stops_the_deploy():
    assert not any("auto-approve" in step.get("run", "") for step in STEPS)
    assert not any("continue-on-error" in step for step in STEPS)
    always = [step["name"] for step in STEPS if "always()" in step.get("if", "")]
    assert always == ["Switch the database off again"]

"""Copies the champion model from one catalog to another, so prod gets the model from dev.

The version tags are copied too, plus one that says where the model came from. If prod already has
that version, nothing happens.
"""

import argparse

from .config import Layout
from .training import ALIAS

SOURCE = "copied_from"


def promote(client, source: str, target: str) -> str | None:
    """Make the champion of ``source`` the champion of ``target`` too. Returns its new version."""
    from mlflow.exceptions import MlflowException

    champion = client.get_model_version_by_alias(source, ALIAS)
    origin = f"{source}/{champion.version}"
    try:
        if client.get_model_version_by_alias(target, ALIAS).tags.get(SOURCE) == origin:
            return None
    except MlflowException as error:
        if error.error_code not in ("RESOURCE_DOES_NOT_EXIST", "NOT_FOUND"):
            raise
    copy = client.copy_model_version(f"models:/{source}/{champion.version}", target)
    for key, value in {**champion.tags, SOURCE: origin}.items():
        client.set_model_version_tag(target, copy.version, key, value)
    # Do this last. The champion can't be used without its threshold tag
    client.set_registered_model_alias(target, ALIAS, copy.version)
    return str(copy.version)


def main(argv: list[str] | None = None) -> None:
    import mlflow

    parser = argparse.ArgumentParser(prog="promote_model", description=__doc__)
    parser.add_argument("--from-catalog", required=True)
    parser.add_argument("--catalog", required=True)
    args = parser.parse_args(argv)
    source, target = Layout(args.from_catalog).model, Layout(args.catalog).model
    mlflow.set_registry_uri("databricks-uc")
    version = promote(mlflow.MlflowClient(), source, target)
    if version is None:
        print(f"INFO  {target} already has the champion of {source}")
    else:
        print(f"INFO  the champion of {source} is now version {version} of {target}")

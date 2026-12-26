"""Copying a champion model between catalogs, with a real local model registry."""

import mlflow
import pytest
from mlflow.exceptions import MlflowException

from upi_sentinel.promotion import promote
from upi_sentinel.scoring import ALIAS

DEV, PROD = "dev.gold.fraud_model", "prod.gold.fraud_model"


@pytest.fixture
def client(tmp_path):
    store = (tmp_path / "store").as_uri()
    return mlflow.MlflowClient(tracking_uri=store, registry_uri=store)


def add_champion(client, folder, threshold):
    folder.mkdir(exist_ok=True)
    version = client.create_model_version(DEV, str(folder)).version
    client.set_model_version_tag(DEV, version, "threshold", threshold)
    client.set_registered_model_alias(DEV, ALIAS, version)


def test_prod_gets_each_champion_once(client, tmp_path):
    client.create_registered_model(DEV)
    add_champion(client, tmp_path / "m", "0.5")
    assert promote(client, DEV, PROD) == "1"
    champion = client.get_model_version_by_alias(PROD, ALIAS)
    assert champion.tags == {"threshold": "0.5", "copied_from": f"{DEV}/1"}
    assert promote(client, DEV, PROD) is None

    add_champion(client, tmp_path / "m", "0.7")
    assert promote(client, DEV, PROD) == "2"
    assert client.get_model_version_by_alias(PROD, ALIAS).tags["threshold"] == "0.7"


def test_without_a_champion_nothing_is_promoted(client):
    client.create_registered_model(DEV)
    with pytest.raises(MlflowException):
        promote(client, DEV, PROD)

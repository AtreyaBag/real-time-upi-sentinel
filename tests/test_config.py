import pytest

from upi_sentinel.config import Layout


def test_table_names_use_the_target_catalog():
    assert Layout("upi_sentinel_dev").table("silver", "payments") == (
        "upi_sentinel_dev.silver.payments"
    )


def test_landing_path_points_at_the_bronze_volume():
    assert Layout("upi_sentinel_prod").landing_path == ("/Volumes/upi_sentinel_prod/bronze/landing")


@pytest.mark.parametrize("catalog", ["", "dev; DROP TABLE x", "a.b"])
def test_invalid_catalog_is_rejected(catalog):
    with pytest.raises(ValueError):
        Layout(catalog)

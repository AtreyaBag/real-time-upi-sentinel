"""Names of the Unity Catalog objects, derived from the target's catalog."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Layout:
    """Where each layer lives. The bundle passes ``catalog`` in for the current target."""

    catalog: str

    def __post_init__(self) -> None:
        if not self.catalog.replace("_", "").isalnum():
            raise ValueError(f"Invalid catalog name: {self.catalog!r}")

    def table(self, schema: str, name: str) -> str:
        return f"{self.catalog}.{schema}.{name}"

    @property
    def model(self) -> str:
        return self.table("gold", "fraud_model")

    @property
    def landing_path(self) -> str:
        return f"/Volumes/{self.catalog}/bronze/landing"

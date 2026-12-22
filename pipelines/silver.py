"""Silver: typed, checked, deduplicated and enriched payments, and profile history."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from upi_sentinel import transforms
from upi_sentinel.config import Layout
from upi_sentinel.feeds import CUSTOMERS, FEEDS, MERCHANTS, PAYMENTS, Feed

layout = Layout(spark.conf.get("upi.catalog"))


def split_by_quality(feed: Feed) -> None:
    """Check each row once, then send it to the clean path or to quarantine."""

    @dp.table(name=f"{feed.name}_checked", private=True)
    @dp.expect_all(feed.rules)  # Counts failures per rule in the pipeline's event log
    def checked():
        return transforms.check(
            spark.readStream.table(layout.table("bronze", feed.name)),
            feed,
        )

    @dp.table(
        name=layout.table("silver", f"{feed.name}_quarantine"),
        comment=f"Rows of the {feed.name} feed that failed a rule, with the reasons",
    )
    def quarantine():
        return transforms.quarantined(spark.readStream.table(f"{feed.name}_checked"), feed)


def keep_history(feed: Feed) -> None:
    """One row per profile version (SCD type 2), in order even if changes arrive out of order."""
    changes, target = f"{feed.name}_changes", layout.table("silver", feed.name)

    @dp.temporary_view(name=changes)
    def valid_changes():
        return transforms.valid(spark.readStream.table(f"{feed.name}_checked"), feed)

    dp.create_streaming_table(
        name=target,
        comment=f"History of {feed.name}. The current version has no __END_AT.",
        cluster_by=["vpa"],
    )
    dp.create_auto_cdc_flow(
        target=target,
        source=changes,
        keys=[feed.key],
        sequence_by=F.col("updated_at"),
        # A repeated snapshot must not look like a change
        except_column_list=transforms.ARRIVAL,
        stored_as_scd_type=2,
    )


for feed in FEEDS:
    split_by_quality(feed)

for feed in (CUSTOMERS, MERCHANTS):
    keep_history(feed)


@dp.table(
    name=layout.table("silver", PAYMENTS.name),
    comment="Valid payments, one row for each txn_id",
    cluster_by=["event_ts"],
)
def payments():
    checked = (
        # If this table is ever rebuilt, replay rows in arrival order so none looks late
        spark.readStream.option("withEventTimeOrder", "true").table(f"{PAYMENTS.name}_checked")
    )
    return transforms.drop_repeats(transforms.valid(checked, PAYMENTS))


@dp.table(
    name=layout.table("silver", "payments_enriched"),
    comment="Payments with payer and payee details as they were at the time of payment",
    cluster_by=["event_ts"],
)
@dp.expect("payer_known", "payer_customer_id IS NOT NULL")
@dp.expect("payee_known", "coalesce(payee_customer_id, payee_merchant_id) IS NOT NULL")
def payments_enriched():
    return transforms.enrich(
        spark.readStream.table(layout.table("silver", PAYMENTS.name)),
        spark.read.table(layout.table("silver", CUSTOMERS.name)),
        spark.read.table(layout.table("silver", MERCHANTS.name)),
    )

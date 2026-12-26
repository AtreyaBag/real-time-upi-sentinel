"""Bronze: every row exactly as it arrived, as text, plus when and from which file."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from upi_sentinel import governance
from upi_sentinel.config import Layout
from upi_sentinel.feeds import FEEDS, Feed

layout = Layout(spark.conf.get("upi.catalog"))
governance.require_reader(spark)


def ingest(feed: Feed) -> None:
    @dp.table(
        name=layout.table("bronze", feed.name),
        comment=f"The {feed.name} feed as received. Unexpected data is kept in _rescued_data.",
    )
    def bronze():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaHints", feed.schema_hints)
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .load(f"{layout.landing_path}/{feed.name}/")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
        )


for feed in FEEDS:
    ingest(feed)

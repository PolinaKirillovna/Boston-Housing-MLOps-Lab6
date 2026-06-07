"""Seed the Cassandra source table with OpenFoodFacts products.

This is a one-off setup step (run before the model): it reads the downloaded
CSV export, takes the configured sample, maps the raw columns onto the
canonical protocol schema and writes them into ``openfoodfacts.products`` via
the spark-cassandra-connector. The model then reads from that table on every run.
"""

import logging

from pyspark.sql.functions import col

from src.config import load_config
from src.data import protocol
from src.data.loader import ProductDataLoader
from src.spark.session import build_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("seed")

_CASSANDRA_FORMAT = "org.apache.spark.sql.cassandra"


def run() -> None:
    config = load_config()
    spark = build_spark_session(config)
    try:
        loader = ProductDataLoader(spark, config)
        sampled = loader.sample(loader.load())

        # Map raw CSV columns -> canonical schema, cast features to double.
        projected = sampled.select(
            col(f"`{protocol.CSV_ID_COLUMN}`").alias(protocol.ID_COLUMN),
            *[
                col(f"`{raw}`").cast("double").alias(canonical)
                for raw, canonical in protocol.CSV_TO_CANONICAL.items()
            ],
        )

        # The Cassandra partition key (code) must be present and non-empty.
        ready = projected.filter(
            col(protocol.ID_COLUMN).isNotNull() & (col(protocol.ID_COLUMN) != "")
        ).dropDuplicates([protocol.ID_COLUMN])

        count = ready.count()
        logger.info("Seeding %d products into %s.%s", count, protocol.KEYSPACE, protocol.PRODUCTS_TABLE)

        (
            ready.write.format(_CASSANDRA_FORMAT)
            .options(keyspace=protocol.KEYSPACE, table=protocol.PRODUCTS_TABLE)
            .mode("append")
            .save()
        )
        logger.info("Seeding complete.")
    finally:
        spark.stop()


if __name__ == "__main__":
    run()

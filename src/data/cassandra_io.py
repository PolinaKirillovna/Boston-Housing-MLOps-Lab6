"""Cassandra implementation of the model <-> source protocol.

Uses the DataStax ``spark-cassandra-connector`` (baked into the image) through
Spark's DataFrame API:

* ``read_products`` issues the *fetch source* operation - it loads the input
  products at the start of every model run;
* ``write_clusters`` issues the *push results* operation - it stores the model's
  cluster assignments as soon as the run finishes.

The connection host is configured on the Spark session (see ``session.py``).
"""

from configparser import ConfigParser
from typing import Optional

from pyspark.sql import DataFrame, SparkSession

from src.config import load_config
from src.data import protocol

_CASSANDRA_FORMAT = "org.apache.spark.sql.cassandra"


class CassandraIO:
    """Reads source products from / writes results to Cassandra."""

    def __init__(self, spark: SparkSession, config: Optional[ConfigParser] = None) -> None:
        self.spark = spark
        self.config = config or load_config()

    def read_products(self) -> DataFrame:
        """Fetch the source products (id + numeric features) from Cassandra."""
        df = (
            self.spark.read.format(_CASSANDRA_FORMAT)
            .options(keyspace=protocol.KEYSPACE, table=protocol.PRODUCTS_TABLE)
            .load()
        )
        # Project to exactly the columns the protocol promises, in a stable order.
        return df.select(*protocol.source_columns())

    def write_clusters(self, df: DataFrame) -> None:
        """Push the model results (id + cluster + run timestamp) to Cassandra."""
        (
            df.select(*protocol.RESULT_COLUMNS)
            .write.format(_CASSANDRA_FORMAT)
            .options(keyspace=protocol.KEYSPACE, table=protocol.CLUSTERS_TABLE)
            .mode("append")
            .save()
        )

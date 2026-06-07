"""Spark session factory.

All Spark configuration lives here, in a dedicated module, so that resource
settings (memory, parallelism) and the Cassandra connection are defined in one
place and kept out of the business logic.
"""

from configparser import ConfigParser
from typing import Optional

from pyspark.sql import SparkSession

from src.config import load_config


def build_spark_session(config: Optional[ConfigParser] = None) -> SparkSession:
    config = config or load_config()
    spark_cfg = config["spark"]

    builder = (
        SparkSession.builder.appName(spark_cfg["app_name"])
        .master(spark_cfg["master"])
        .config("spark.driver.memory", spark_cfg["driver_memory"])
        .config("spark.sql.shuffle.partitions", spark_cfg["shuffle_partitions"])
        .config("spark.ui.showConsoleProgress", "false")
    )

    # Point the bundled spark-cassandra-connector at the Cassandra node.
    if config.has_section("cassandra"):
        cassandra_cfg = config["cassandra"]
        builder = builder.config(
            "spark.cassandra.connection.host", cassandra_cfg.get("host", "cassandra")
        ).config(
            "spark.cassandra.connection.port", cassandra_cfg.get("port", "9042")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(spark_cfg.get("log_level", "WARN"))
    return spark

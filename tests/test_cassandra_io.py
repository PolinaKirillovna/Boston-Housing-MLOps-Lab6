"""Tests for CassandraIO using mocks (no running Cassandra required).

These verify that the read/write calls hit the spark-cassandra-connector with
the correct format, keyspace, table and write mode - i.e. that the protocol is
wired up correctly.
"""

from unittest.mock import MagicMock

from src.config import load_config
from src.data import protocol
from src.data.cassandra_io import CassandraIO

CASSANDRA_FORMAT = "org.apache.spark.sql.cassandra"


def test_read_products_uses_connector():
    spark = MagicMock()
    reader = spark.read.format.return_value
    reader.options.return_value = reader
    loaded = reader.load.return_value

    io = CassandraIO(spark, load_config())
    io.read_products()

    spark.read.format.assert_called_once_with(CASSANDRA_FORMAT)
    reader.options.assert_called_once_with(
        keyspace=protocol.KEYSPACE, table=protocol.PRODUCTS_TABLE
    )
    loaded.select.assert_called_once_with(*protocol.source_columns())


def test_write_clusters_appends_to_results_table():
    io = CassandraIO(MagicMock(), load_config())

    df = MagicMock()
    projected = df.select.return_value
    writer = projected.write.format.return_value
    writer.options.return_value = writer
    writer.mode.return_value = writer

    io.write_clusters(df)

    df.select.assert_called_once_with(*protocol.RESULT_COLUMNS)
    projected.write.format.assert_called_once_with(CASSANDRA_FORMAT)
    writer.options.assert_called_once_with(
        keyspace=protocol.KEYSPACE, table=protocol.CLUSTERS_TABLE
    )
    writer.mode.assert_called_once_with("append")
    writer.save.assert_called_once()

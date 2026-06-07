"""Clustering model entrypoint (Lab 6: Cassandra-backed source).

On every run the model:
  1. fetches the source products from Cassandra (the *fetch source* step);
  2. cleans + builds nutritional features and runs k-means;
  3. writes the per-product cluster assignment back to Cassandra immediately on
     completion (the *push results* step).

The model talks to the source only through ``CassandraIO``, which implements
the interaction protocol defined in ``src/data/protocol.py``.
"""

import logging

from pyspark.sql.functions import current_timestamp

from src.clustering.kmeans import KMeansClusterer
from src.config import load_config
from src.data import protocol
from src.data.cassandra_io import CassandraIO
from src.features.preprocess import FeaturePreprocessor
from src.spark.session import build_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("clustering")


def run() -> None:
    config = load_config()
    spark = build_spark_session(config)
    try:
        # 1. Fetch source data from Cassandra on every run.
        io = CassandraIO(spark, config)
        products = io.read_products()
        logger.info("Products read from source: %d", products.count())

        # 2. Preprocess and cluster.
        preprocessor = FeaturePreprocessor(config)
        cleaned = preprocessor.clean(products)
        logger.info("Rows after cleaning: %d", cleaned.count())
        features = preprocessor.assemble(cleaned)

        clusterer = KMeansClusterer(config)
        clusterer.fit(features)
        predictions = clusterer.transform(features)
        logger.info("Cluster sizes: %s", clusterer.cluster_sizes())
        logger.info("Silhouette score: %.4f", clusterer.silhouette(predictions))

        # 3. Push results back to Cassandra immediately on completion.
        results = predictions.select(
            protocol.ID_COLUMN, protocol.CLUSTER_COLUMN
        ).withColumn(protocol.RUN_TS_COLUMN, current_timestamp())
        io.write_clusters(results)
        logger.info(
            "Wrote %d cluster assignments to %s.%s",
            results.count(),
            protocol.KEYSPACE,
            protocol.CLUSTERS_TABLE,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    run()

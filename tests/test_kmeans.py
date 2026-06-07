"""Tests for the k-means clusterer."""

from src.clustering.kmeans import KMeansClusterer
from src.config import load_config
from src.data import protocol
from src.features.preprocess import FeaturePreprocessor


def _cols():
    return list(protocol.FEATURE_COLUMNS)


def test_kmeans_fit_and_sizes(spark):
    cols = _cols()
    rows = [(f"a{i}",) + tuple(1.0 for _ in cols) for i in range(10)]
    rows += [(f"b{i}",) + tuple(100.0 for _ in cols) for i in range(10)]
    df = spark.createDataFrame(rows, [protocol.ID_COLUMN] + cols)

    features = FeaturePreprocessor(load_config()).assemble(df)

    clusterer = KMeansClusterer(load_config())
    clusterer.k = 2
    clusterer.fit(features)
    predictions = clusterer.transform(features)

    assert predictions.count() == 20
    assert protocol.CLUSTER_COLUMN in predictions.columns
    assert len(clusterer.cluster_sizes()) == 2
    assert sum(clusterer.cluster_sizes()) == 20

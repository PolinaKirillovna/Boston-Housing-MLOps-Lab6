"""Tests for the model <-> source protocol definition."""

from src.data import protocol


def test_feature_columns_are_cql_safe():
    # No hyphens (would be invalid Cassandra column identifiers).
    assert all("-" not in c for c in protocol.FEATURE_COLUMNS)
    assert len(protocol.FEATURE_COLUMNS) == 8


def test_source_columns_start_with_id():
    cols = protocol.source_columns()
    assert cols[0] == protocol.ID_COLUMN
    assert cols[1:] == protocol.FEATURE_COLUMNS


def test_csv_mapping_targets_canonical_features():
    # Every CSV column maps onto a declared canonical feature.
    assert set(protocol.CSV_TO_CANONICAL.values()) == set(protocol.FEATURE_COLUMNS)
    # The hyphenated CSV column is renamed to an underscore name.
    assert protocol.CSV_TO_CANONICAL["saturated-fat_100g"] == "saturated_fat_100g"


def test_result_columns():
    assert protocol.RESULT_COLUMNS == [
        protocol.ID_COLUMN,
        protocol.CLUSTER_COLUMN,
        protocol.RUN_TS_COLUMN,
    ]

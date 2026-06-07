"""Tests for feature preprocessing (id is carried through)."""

from src.config import load_config
from src.data import protocol
from src.features.preprocess import FeaturePreprocessor, parse_value


def _cols():
    return list(protocol.FEATURE_COLUMNS)


def test_parse_value_valid():
    assert parse_value("3.5") == 3.5
    assert parse_value("0") == 0.0
    assert parse_value(2.0) == 2.0


def test_parse_value_invalid():
    assert parse_value("abc") is None
    assert parse_value(None) is None
    assert parse_value("-1") is None
    assert parse_value("999999") is None


def test_clean_drops_invalid_and_keeps_id(spark):
    cols = _cols()
    good = ("0001",) + tuple(1.0 for _ in cols)
    bad = ("0002",) + (-1.0,) + tuple(1.0 for _ in cols[1:])  # negative -> dropped
    df = spark.createDataFrame([good, bad], [protocol.ID_COLUMN] + cols)

    cleaned = FeaturePreprocessor(load_config()).clean(df)
    rows = cleaned.collect()
    assert len(rows) == 1
    assert rows[0][protocol.ID_COLUMN] == "0001"
    assert protocol.ID_COLUMN in cleaned.columns


def test_assemble_produces_features_and_keeps_id(spark):
    cols = _cols()
    rows = [(f"{i:04d}",) + tuple(float(i + j) for j in range(len(cols))) for i in range(6)]
    df = spark.createDataFrame(rows, [protocol.ID_COLUMN] + cols)

    out = FeaturePreprocessor(load_config()).assemble(df)
    assert "features" in out.columns
    assert protocol.ID_COLUMN in out.columns
    assert out.count() == 6

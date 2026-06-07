"""Feature preparation for clustering.

All work stays inside Spark (RDD / DataFrame APIs) - we never collect the data
into pandas. The numeric parsing and outlier filtering are done on an RDD.

The product id (``code``) is carried through untouched so that every cluster
assignment can be written back to the source keyed by product.
"""

import math
from configparser import ConfigParser
from typing import List, Optional

from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql.functions import col
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from src.config import load_config
from src.data import protocol

# Plausible per-100g upper bound (grams or kJ for energy); values outside are noise.
MAX_PLAUSIBLE_VALUE = 10000.0


def parse_value(raw) -> Optional[float]:
    """Parse a raw cell into a float, or return None if missing/implausible."""
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(value):  # reject NaN and +/-inf
        return None
    if value < 0.0 or value > MAX_PLAUSIBLE_VALUE:
        return None
    return value


class FeaturePreprocessor:
    """Turns raw product rows into a scaled feature vector for clustering."""

    def __init__(self, config: Optional[ConfigParser] = None) -> None:
        self.config = config or load_config()
        self.id_col: str = protocol.ID_COLUMN
        self.feature_cols: List[str] = list(protocol.FEATURE_COLUMNS)

    def clean(self, df: DataFrame) -> DataFrame:
        """Drop invalid rows via RDD while preserving the product id.

        Null cells are removed in the JVM *before* any row is shipped to a
        Python worker, so a missing value is never pickled as a null string
        (which crashes Spark's Python writer). The numeric parsing / outlier
        filtering then runs on an RDD, never via pandas. Finally the result is
        materialised once and its lineage truncated, so downstream consumers
        (e.g. KMeans, which re-reads its input) never recompute this Python step.
        """
        id_col = self.id_col
        cols = self.feature_cols
        n = len(cols)
        parse = parse_value  # module-level function: safe to ship to executors

        selected = df.select(id_col, *cols)
        # Drop rows missing the id or any feature, in the JVM.
        non_null = selected.na.drop(subset=[id_col] + cols)

        def to_clean_row(row):
            values = [parse(row[i + 1]) for i in range(n)]
            if any(v is None for v in values):
                return None
            return tuple([row[0]] + values)

        cleaned_rdd = non_null.rdd.map(to_clean_row).filter(lambda r: r is not None)

        schema = StructType(
            [StructField(id_col, StringType(), False)]
            + [StructField(name, DoubleType(), False) for name in cols]
        )
        cleaned = df.sparkSession.createDataFrame(cleaned_rdd, schema)
        return cleaned.localCheckpoint(eager=True)

    def assemble(self, df: DataFrame) -> DataFrame:
        """Assemble and standardise features into a single 'features' vector.

        The id column and all inputs are preserved on the output rows.
        """
        assembler = VectorAssembler(
            inputCols=self.feature_cols, outputCol="raw_features", handleInvalid="skip"
        )
        scaler = StandardScaler(
            inputCol="raw_features", outputCol="features", withMean=True, withStd=True
        )
        pipeline = Pipeline(stages=[assembler, scaler])
        return pipeline.fit(df).transform(df)

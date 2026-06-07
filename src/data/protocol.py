"""Model <-> data-source interaction protocol (single source of truth).

This module defines the *contract* between the clustering model and the data
source, independent of any concrete storage engine. Lab 6 implements it against
Cassandra (see ``cassandra_io.py``); Lab 7 will implement the same contract in
the Scala data mart, so the model never changes when the backing store does.

The contract has two operations:

* **fetch source** - read the input products (an id plus the numeric feature
  columns) at the start of every model run;
* **push results** - write the cluster assignment for every product right after
  the model finishes.

Identifiers below are valid CQL identifiers (no hyphens), so they map 1:1 onto
Cassandra columns.
"""

from typing import Dict, List

# --- Storage location -------------------------------------------------------
KEYSPACE: str = "openfoodfacts"
PRODUCTS_TABLE: str = "products"          # source: raw product features
CLUSTERS_TABLE: str = "product_clusters"  # sink: model results

# --- Canonical schema -------------------------------------------------------
ID_COLUMN: str = "code"            # product barcode, partition key
CLUSTER_COLUMN: str = "cluster"    # assigned cluster id
RUN_TS_COLUMN: str = "run_ts"      # when the assignment was produced

# Numeric features used for clustering, named as stored in Cassandra.
FEATURE_COLUMNS: List[str] = [
    "energy_100g",
    "fat_100g",
    "saturated_fat_100g",
    "carbohydrates_100g",
    "sugars_100g",
    "proteins_100g",
    "salt_100g",
    "fiber_100g",
]

# The OpenFoodFacts CSV header uses a hyphen in one column; map it to the
# canonical (CQL-safe) name when seeding the source.
CSV_TO_CANONICAL: Dict[str, str] = {
    "energy_100g": "energy_100g",
    "fat_100g": "fat_100g",
    "saturated-fat_100g": "saturated_fat_100g",
    "carbohydrates_100g": "carbohydrates_100g",
    "sugars_100g": "sugars_100g",
    "proteins_100g": "proteins_100g",
    "salt_100g": "salt_100g",
    "fiber_100g": "fiber_100g",
}

# The raw CSV column that carries the product id.
CSV_ID_COLUMN: str = "code"

# Columns the model writes back as its result.
RESULT_COLUMNS: List[str] = [ID_COLUMN, CLUSTER_COLUMN, RUN_TS_COLUMN]


def source_columns() -> List[str]:
    """Columns the model expects to read from the source (id + features)."""
    return [ID_COLUMN] + FEATURE_COLUMNS

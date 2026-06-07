-- Data storage format for the Cassandra source (Lab 6).
-- Applied once at startup by the cassandra-init service.

CREATE KEYSPACE IF NOT EXISTS openfoodfacts
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Source table: one row per product, keyed by its barcode.
-- Numeric nutrition features are stored as doubles; missing values stay null.
CREATE TABLE IF NOT EXISTS openfoodfacts.products (
    code               text PRIMARY KEY,
    energy_100g        double,
    fat_100g           double,
    saturated_fat_100g double,
    carbohydrates_100g double,
    sugars_100g        double,
    proteins_100g      double,
    salt_100g          double,
    fiber_100g         double
);

-- Results table: the cluster assigned to each product, with the run timestamp.
CREATE TABLE IF NOT EXISTS openfoodfacts.product_clusters (
    code    text PRIMARY KEY,
    cluster int,
    run_ts  timestamp
);

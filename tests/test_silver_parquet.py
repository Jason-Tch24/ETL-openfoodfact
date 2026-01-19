import os
import pytest

SILVER_PATH = os.path.join("data", "silver", "products_silver.parquet")

REQUIRED_COLS_STRICT = {
    "code",
    "product_name",
    "categories",
    "energy_kcal_100g",
    "nutriscore_grade",
    "nova_group",
}

BRAND_COL_CANDIDATES = {"brand", "brands", "brands_tags", "brands_original", "brand_name"}
LAST_MODIFIED_CANDIDATES = {"last_modified_t", "last_modified_datetime", "last_modified", "last_modified_ts", "updated_t"}


def test_silver_file_exists():
    assert os.path.exists(SILVER_PATH), f"Silver parquet not found: {SILVER_PATH}"


def test_silver_readable_and_schema():
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F
    except Exception as e:
        pytest.fail(f"PySpark import failed: {e}")

    spark = (
        SparkSession.builder
        .appName("test_silver_parquet")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.parquet(SILVER_PATH)
    cols = set(df.columns)

    missing = REQUIRED_COLS_STRICT - cols
    assert not missing, f"Missing required columns in silver: {missing}"

    # On accepte plusieurs noms possibles (selon ton pipeline)
    assert cols.intersection(BRAND_COL_CANDIDATES), (
        f"No brand column found in silver (expected one of {sorted(BRAND_COL_CANDIDATES)}). "
        f"Available: {sorted(cols)}"
    )
    assert cols.intersection(LAST_MODIFIED_CANDIDATES), (
        f"No last_modified column found in silver (expected one of {sorted(LAST_MODIFIED_CANDIDATES)}). "
        f"Available: {sorted(cols)}"
    )

    n = df.count()
    assert n > 0, "Silver is empty"

    n_code_null = df.filter(F.col("code").isNull() | (F.length(F.trim(F.col("code"))) == 0)).count()
    assert n_code_null == 0, f"Found {n_code_null} rows with NULL/empty code in silver"

    spark.stop()

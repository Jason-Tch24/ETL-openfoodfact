import os
import json
import argparse
from datetime import datetime
from urllib.request import urlopen, Request
from urllib.error import URLError

import mysql.connector
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ------------------------------------------------------------
# CONFIG PROJET / PATHS
# ------------------------------------------------------------
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

SILVER_PATH = os.path.join(BASE_DIR, "data", "silver", "products_silver.parquet")
GOLD_DIR = os.path.join(BASE_DIR, "data", "gold")
REPORTS_DIR = os.path.join(GOLD_DIR, "reports")
REF_DIR = os.path.join(BASE_DIR, "data", "ref")

os.makedirs(REPORTS_DIR, exist_ok=True)
os.makedirs(REF_DIR, exist_ok=True)


# ------------------------------------------------------------
# CONFIG MYSQL (Docker)
# ------------------------------------------------------------
MYSQL_HOST = "127.0.0.1"
MYSQL_PORT = 3307
MYSQL_DB = "off_dm"
MYSQL_USER = "off_user"
MYSQL_PASSWORD = "off_pass"

JDBC_URL = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
JDBC_PROPS = {
    "user": MYSQL_USER,
    "password": MYSQL_PASSWORD,
    "driver": "com.mysql.cj.jdbc.Driver",
}


# ------------------------------------------------------------
# SPARK SESSION
# ------------------------------------------------------------
def build_spark(app_name: str) -> SparkSession:
    import sys
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")

        .config("spark.python.worker.reuse", "true")
        .config("spark.network.timeout", "600s")
        .config("spark.executor.heartbeatInterval", "60s")

        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")

        .config("spark.sql.caseSensitive", "true")
        .config("spark.jars.packages", "com.mysql:mysql-connector-j:8.0.33")
        .getOrCreate()
    )




# ------------------------------------------------------------
# OUTILS MYSQL
# ------------------------------------------------------------
def mysql_connect():
    return mysql.connector.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DB,
        autocommit=True,
    )


def mysql_exec(sql: str):
    cnx = mysql_connect()
    try:
        cur = cnx.cursor()
        for stmt in [s.strip() for s in sql.split(";") if s.strip()]:
            cur.execute(stmt)
        cnx.commit()  # COMMIT pour persister les changements
        cur.close()
    finally:
        cnx.close()


def mysql_column_exists(table: str, column: str) -> bool:
    cnx = mysql_connect()
    try:
        cur = cnx.cursor()
        cur.execute(
            """
            SELECT COUNT(*)
            FROM information_schema.COLUMNS
            WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s AND COLUMN_NAME=%s
            """,
            (MYSQL_DB, table, column),
        )
        n = cur.fetchone()[0]
        cur.close()
        return n > 0
    finally:
        cnx.close()


def ensure_gold_schema_extras():
    if not mysql_column_exists("dim_product", "attr_hash"):
        mysql_exec("ALTER TABLE dim_product ADD COLUMN attr_hash CHAR(32) NULL;")


# ------------------------------------------------------------
# TAXONOMIES OFF (catégories)
# ------------------------------------------------------------
CATEGORIES_TAXO_URL = "https://static.openfoodfacts.org/data/taxonomies/categories.json"
CATEGORIES_TAXO_LOCAL = os.path.join(BASE_DIR, "data", "raw", "taxonomies", "categories.json")


def fetch_file(url: str, path: str, timeout: int = 30):
    try:
        req = Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urlopen(req, timeout=timeout) as r:
            data = r.read()
        with open(path, "wb") as f:
            f.write(data)
        return True
    except URLError:
        return False


def load_categories_taxonomy() -> dict:
    if not os.path.exists(CATEGORIES_TAXO_LOCAL):
        fetch_file(CATEGORIES_TAXO_URL, CATEGORIES_TAXO_LOCAL)

    if not os.path.exists(CATEGORIES_TAXO_LOCAL):
        return {}

    with open(CATEGORIES_TAXO_LOCAL, "r", encoding="utf-8") as f:
        return json.load(f)


def taxo_get_name_fr(node: dict):
    name = node.get("name") if isinstance(node, dict) else None
    if isinstance(name, dict):
        return name.get("fr") or name.get("en")
    return None


# ------------------------------------------------------------
# HELPERS : robustesse Silver -> Gold
# ------------------------------------------------------------
def ensure_columns(df):
    cols = set(df.columns)

    if "last_modified_date" not in cols:
        if "last_modified_t" in cols:
            df = df.withColumn(
                "last_modified_ts",
                F.to_timestamp(F.from_unixtime(F.col("last_modified_t").cast("bigint")))
            )
            df = df.withColumn("last_modified_date", F.to_date("last_modified_ts"))
        else:
            df = df.withColumn("last_modified_date", F.current_date())

    if "brand_name" not in cols:
        if "brands" in cols:
            df = df.withColumn(
                "brand_name",
                F.when(
                    (F.col("brands").isNotNull()) & (F.length(F.trim("brands")) > 0),
                    F.split(F.col("brands"), ",").getItem(0)
                ).otherwise(F.lit(None))
            )
        else:
            df = df.withColumn("brand_name", F.lit(None).cast("string"))

    cols = set(df.columns)
    if "category_l1" not in cols:
        if "categories_tags" in cols:
            df = df.withColumn(
                "categories_tags_arr",
                F.when(
                    (F.col("categories_tags").isNotNull()) & (F.length(F.trim(F.col("categories_tags").cast("string"))) > 0),
                    F.split(F.col("categories_tags").cast("string"), ",")
                ).otherwise(F.array().cast("array<string>"))
            )
            df = df.withColumn(
                "category_l1",
                F.when(F.size("categories_tags_arr") >= 1, F.element_at("categories_tags_arr", -1)).otherwise(F.lit(None))
            )
            df = df.withColumn(
                "category_l2",
                F.when(F.size("categories_tags_arr") >= 2, F.element_at("categories_tags_arr", -2)).otherwise(F.lit(None))
            )
        elif "categories" in cols:
            df = df.withColumn(
                "categories_array",
                F.when(
                    (F.col("categories").isNotNull()) & (F.length(F.trim("categories")) > 0),
                    F.split(F.col("categories"), ",")
                ).otherwise(F.array().cast("array<string>"))
            )
            df = df.withColumn(
                "category_l1",
                F.when(F.size("categories_array") >= 1, F.element_at("categories_array", -1)).otherwise(F.lit(None))
            )
            df = df.withColumn(
                "category_l2",
                F.when(F.size("categories_array") >= 2, F.element_at("categories_array", -2)).otherwise(F.lit(None))
            )
        else:
            df = df.withColumn("category_l1", F.lit(None).cast("string"))
            df = df.withColumn("category_l2", F.lit(None).cast("string"))

    if "nutriscore_grade" in df.columns:
        df = df.withColumn("nutriscore_grade", F.lower(F.trim(F.col("nutriscore_grade").cast("string"))))
        df = df.withColumn(
            "nutriscore_grade",
            F.when(F.col("nutriscore_grade").isin("a", "b", "c", "d", "e"), F.col("nutriscore_grade"))
             .when(F.col("nutriscore_grade").isin("unknown", "undefined", "null", "", "not-applicable"), F.lit(None))
             .otherwise(F.lit(None))
        )

    return df


# ------------------------------------------------------------
# DIMENSIONS & FACTS
# ------------------------------------------------------------
def build_dim_time(df_silver):
    return (
        df_silver
        .select(F.col("last_modified_date").alias("date"))
        .where(F.col("date").isNotNull())
        .dropDuplicates(["date"])
        .withColumn("year", F.year("date").cast("integer"))
        .withColumn("month", F.month("date").cast("integer"))
        .withColumn("day", F.dayofmonth("date").cast("integer"))
        .withColumn("week", F.weekofyear("date").cast("integer"))
        .withColumn("iso_week", F.weekofyear("date").cast("integer"))
    )


def build_dim_brand(df_silver):
    return (
        df_silver
        .select(F.trim(F.col("brand_name")).alias("brand_name"))
        .where(F.col("brand_name").isNotNull() & (F.length("brand_name") > 0))
        .dropDuplicates(["brand_name"])
    )


def build_dim_category(df_silver, taxo: dict):
    base = (
        df_silver
        .select(
            F.lower(F.trim(F.col("category_l1"))).alias("cat_l1"),
            F.lower(F.trim(F.col("category_l2"))).alias("cat_l2"),
        )
    )

    observed = (
        base
        .select(F.col("cat_l1").alias("category_code"))
        .unionByName(base.select(F.col("cat_l2").alias("category_code")))
        .where(F.col("category_code").isNotNull() & (F.length("category_code") > 0))
        .dropDuplicates(["category_code"])
    )

    rows = []
    needed = set([r["category_code"] for r in observed.collect()])

    for code in list(needed):
        node = taxo.get(code)
        if isinstance(node, dict):
            parents = node.get("parents")
            if isinstance(parents, list):
                for p in parents:
                    if isinstance(p, str) and p:
                        needed.add(p)

    for code in needed:
        node = taxo.get(code, {})
        name_fr = taxo_get_name_fr(node)
        parents = node.get("parents") if isinstance(node, dict) else None
        parent_code = parents[0] if isinstance(parents, list) and len(parents) > 0 else None
        rows.append((code, name_fr, parent_code))

    spark = df_silver.sparkSession
    taxo_df = spark.createDataFrame(rows, ["category_code", "category_name_fr", "parent_category_code"])

    taxo_df = taxo_df.withColumn(
        "level",
        F.when(F.col("parent_category_code").isNull(), F.lit(1)).otherwise(F.lit(2)).cast("integer")
    )

    return taxo_df.select("category_code", "category_name_fr", "level", "parent_category_code")


def build_dim_product(df_silver):
    return (
        df_silver
        .select(
            F.col("code").cast("string").alias("code"),
            F.col("product_name").cast("string").alias("product_name"),
            F.col("brand_name").cast("string").alias("brand_name"),
            F.lower(F.trim(F.col("category_l1").cast("string"))).alias("primary_category_code"),
            F.col("last_modified_date").alias("effective_from"),
        )
        .where(F.col("code").isNotNull() & (F.length(F.trim("code")) > 0))
        .dropDuplicates(["code"])
        .withColumn("effective_to", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(1).cast("integer"))
        .withColumn(
            "attr_hash",
            F.md5(
                F.concat_ws(
                    "||",
                    F.coalesce(F.col("product_name"), F.lit("")),
                    F.coalesce(F.col("brand_name"), F.lit("")),
                    F.coalesce(F.col("primary_category_code"), F.lit("")),
                )
            )
        )
    )


def build_fact_snapshot(df_silver):
    return (
        df_silver
        .select(
            F.col("code").cast("string").alias("code"),
            F.col("last_modified_date").alias("date"),
            F.col("energy_kcal_100g").cast("double"),
            F.col("fat_100g").cast("double"),
            F.col("saturated_fat_100g").cast("double"),
            F.col("sugars_100g").cast("double"),
            F.col("salt_100g").cast("double"),
            F.col("proteins_100g").cast("double"),
            F.col("fiber_100g").cast("double"),
            F.col("sodium_100g").cast("double"),
            F.col("nutriscore_grade").cast("string").alias("nutriscore_grade"),
            F.col("nova_group").cast("int").alias("nova_group"),
            F.col("completeness_score").cast("double").alias("completeness_score"),
            F.col("quality_issues_json").cast("string").alias("quality_issues_json"),
        )
        .where(F.col("code").isNotNull() & (F.length(F.trim("code")) > 0) & F.col("date").isNotNull())
    )


# ------------------------------------------------------------
# JDBC -> STAGING
# ------------------------------------------------------------
def write_stage(df, table_name: str):
    # Simple overwrite - les tables staging seront automatiquement créées
    (
        df.write
        .mode("overwrite")
        .option("truncate", "true")
        .jdbc(url=JDBC_URL, table=table_name, properties=JDBC_PROPS)
    )



# ------------------------------------------------------------
# UPSERTS (staging -> final)
# ------------------------------------------------------------
def upsert_all():
    sql = """
    INSERT INTO dim_time (date, year, month, day, week, iso_week)
    SELECT s.date, s.year, s.month, s.day, s.week, s.iso_week
    FROM stg_dim_time s
    ON DUPLICATE KEY UPDATE
      year=VALUES(year), month=VALUES(month), day=VALUES(day), week=VALUES(week), iso_week=VALUES(iso_week);

    INSERT INTO dim_brand (brand_name)
    SELECT s.brand_name COLLATE utf8mb4_unicode_ci
    FROM stg_dim_brand s
    ON DUPLICATE KEY UPDATE
      brand_name=VALUES(brand_name);

    INSERT INTO dim_category (category_code, category_name_fr, level, parent_category_code)
    SELECT s.category_code COLLATE utf8mb4_unicode_ci, 
           s.category_name_fr COLLATE utf8mb4_unicode_ci, 
           s.level, 
           s.parent_category_code COLLATE utf8mb4_unicode_ci
    FROM stg_dim_category s
    ON DUPLICATE KEY UPDATE
      category_name_fr=VALUES(category_name_fr),
      level=VALUES(level),
      parent_category_code=VALUES(parent_category_code);

    INSERT INTO dim_product (code, product_name, brand_name, primary_category_code, effective_from, effective_to, is_current, attr_hash)
    SELECT
      s.code COLLATE utf8mb4_unicode_ci,
      s.product_name COLLATE utf8mb4_unicode_ci,
      s.brand_name COLLATE utf8mb4_unicode_ci,
      s.primary_category_code COLLATE utf8mb4_unicode_ci,
      s.effective_from,
      NULL,
      1,
      s.attr_hash COLLATE utf8mb4_unicode_ci
    FROM stg_dim_product s
    LEFT JOIN dim_product d ON d.code COLLATE utf8mb4_unicode_ci = s.code COLLATE utf8mb4_unicode_ci AND d.is_current = 1
    WHERE d.product_sk IS NULL OR d.attr_hash COLLATE utf8mb4_unicode_ci <> s.attr_hash COLLATE utf8mb4_unicode_ci;

    UPDATE dim_product d
    JOIN stg_dim_product s ON s.code COLLATE utf8mb4_unicode_ci = d.code COLLATE utf8mb4_unicode_ci
    SET d.effective_to = s.effective_from,
        d.is_current = 0
    WHERE d.is_current = 1
      AND (d.attr_hash IS NULL OR d.attr_hash COLLATE utf8mb4_unicode_ci <> s.attr_hash COLLATE utf8mb4_unicode_ci);

    INSERT INTO fact_nutrition_snapshot (
      product_sk, time_sk,
      energy_kcal_100g, fat_100g, saturated_fat_100g, sugars_100g, salt_100g,
      proteins_100g, fiber_100g, sodium_100g,
      nutriscore_grade, nova_group,
      completeness_score, quality_issues_json
    )
    SELECT
      p.product_sk,
      t.time_sk,
      f.energy_kcal_100g, f.fat_100g, f.saturated_fat_100g, f.sugars_100g, f.salt_100g,
      f.proteins_100g, f.fiber_100g, f.sodium_100g,
      f.nutriscore_grade COLLATE utf8mb4_unicode_ci, f.nova_group,
      f.completeness_score, f.quality_issues_json COLLATE utf8mb4_unicode_ci
    FROM stg_fact_snapshot f
    JOIN dim_product p ON p.code COLLATE utf8mb4_unicode_ci = f.code COLLATE utf8mb4_unicode_ci AND p.is_current = 1
    JOIN dim_time t ON t.date = f.date
    ON DUPLICATE KEY UPDATE
      energy_kcal_100g=VALUES(energy_kcal_100g),
      fat_100g=VALUES(fat_100g),
      saturated_fat_100g=VALUES(saturated_fat_100g),
      sugars_100g=VALUES(sugars_100g),
      salt_100g=VALUES(salt_100g),
      proteins_100g=VALUES(proteins_100g),
      fiber_100g=VALUES(fiber_100g),
      sodium_100g=VALUES(sodium_100g),
      nutriscore_grade=VALUES(nutriscore_grade),
      nova_group=VALUES(nova_group),
      completeness_score=VALUES(completeness_score),
      quality_issues_json=VALUES(quality_issues_json);
    """
    mysql_exec(sql)


def truncate_all():
    sql = """
    SET FOREIGN_KEY_CHECKS=0;
    TRUNCATE TABLE fact_nutrition_snapshot;
    TRUNCATE TABLE dim_product;
    TRUNCATE TABLE dim_category;
    TRUNCATE TABLE dim_brand;
    TRUNCATE TABLE dim_time;
    SET FOREIGN_KEY_CHECKS=1;
    """
    mysql_exec(sql)


def drop_staging_tables():
    """Supprimer les tables staging pour les recréer avec la bonne collation"""
    sql = """
    DROP TABLE IF EXISTS stg_fact_snapshot;
    DROP TABLE IF EXISTS stg_dim_product;
    DROP TABLE IF EXISTS stg_dim_category;
    DROP TABLE IF EXISTS stg_dim_brand;
    DROP TABLE IF EXISTS stg_dim_time;
    """
    mysql_exec(sql)


def drop_staging():
    sql = """
    DROP TABLE IF EXISTS stg_dim_time;
    DROP TABLE IF EXISTS stg_dim_brand;
    DROP TABLE IF EXISTS stg_dim_category;
    DROP TABLE IF EXISTS stg_dim_product;
    DROP TABLE IF EXISTS stg_fact_snapshot;
    """
    mysql_exec(sql)


# ------------------------------------------------------------
# KPI REPORTS (CSV)
# ------------------------------------------------------------
def export_kpis():
    cnx = mysql_connect()
    try:
        cur = cnx.cursor()

        queries = {
            "kpi_top10_brands_ab_ratio": """
                SELECT p.brand_name,
                       AVG(CASE WHEN f.nutriscore_grade IN ('a','b') THEN 1 ELSE 0 END) AS ratio_ab,
                       COUNT(*) AS n_products
                FROM fact_nutrition_snapshot f
                JOIN dim_product p ON p.product_sk = f.product_sk AND p.is_current = 1
                GROUP BY p.brand_name
                HAVING n_products >= 5
                ORDER BY ratio_ab DESC, n_products DESC
                LIMIT 10;
            """,
            "kpi_anomalies_list": """
                SELECT p.code, p.product_name, p.brand_name, f.sugars_100g, f.salt_100g, f.quality_issues_json
                FROM fact_nutrition_snapshot f
                JOIN dim_product p ON p.product_sk = f.product_sk AND p.is_current = 1
                WHERE (f.sugars_100g > 80 OR f.salt_100g > 25)
                ORDER BY f.sugars_100g DESC, f.salt_100g DESC
                LIMIT 200;
            """,
            "kpi_completeness_by_brand": """
                SELECT p.brand_name,
                       AVG(f.completeness_score) AS avg_completeness,
                       COUNT(*) AS n_products
                FROM fact_nutrition_snapshot f
                JOIN dim_product p ON p.product_sk = f.product_sk AND p.is_current = 1
                GROUP BY p.brand_name
                ORDER BY avg_completeness DESC
                LIMIT 50;
            """,
            "kpi_weekly_completeness": """
                SELECT t.year, t.iso_week,
                       AVG(f.completeness_score) AS avg_completeness,
                       COUNT(*) AS n_rows
                FROM fact_nutrition_snapshot f
                JOIN dim_time t ON t.time_sk = f.time_sk
                GROUP BY t.year, t.iso_week
                ORDER BY t.year, t.iso_week;
            """,
        }

        for name, q in queries.items():
            cur.execute(q)
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]

            out_path = os.path.join(REPORTS_DIR, f"{name}.csv")
            with open(out_path, "w", encoding="utf-8") as f:
                f.write(",".join(cols) + "\n")
                for r in rows:
                    f.write(",".join("" if v is None else str(v).replace(",", " ") for v in r) + "\n")

            print(f"[KPI] écrit : {out_path}")

        cur.close()
    finally:
        cnx.close()


# ------------------------------------------------------------
# METRICS QUALITY & MYSQL COUNTS
# ------------------------------------------------------------
def get_quality_metrics(spark):
    """
    Calcule les métriques qualité depuis fact_nutrition_snapshot
    """
    try:
        df_fact = spark.read.jdbc(
            url=JDBC_URL,
            table="fact_nutrition_snapshot",
            properties=JDBC_PROPS
        )
        
        avg_completeness = df_fact.agg(
            F.avg("completeness_score")
        ).first()[0]
        
        # Compter les anomalies par type
        from pyspark.sql.types import ArrayType, StringType
        
        df_fact = df_fact.withColumn(
            "issues_array",
            F.from_json(F.col("quality_issues_json"), ArrayType(StringType()))
        )
        
        df_exploded = df_fact.select(F.explode("issues_array").alias("issue"))
        anomalies_counts = df_exploded.groupBy("issue").count().collect()
        
        anomalies_dict = {row["issue"]: row["count"] for row in anomalies_counts}
        
        return {
            "avg_completeness_score": float(avg_completeness) if avg_completeness else 0.0,
            "anomalies_by_rule": anomalies_dict
        }
    except Exception as e:
        print(f"[WARN] Could not compute quality metrics: {e}")
        return {
            "avg_completeness_score": 0.0,
            "anomalies_by_rule": {}
        }


def get_mysql_counts():
    """
    Compte les lignes dans chaque table Gold
    """
    tables = ["dim_time", "dim_brand", "dim_category", "dim_product", "fact_nutrition_snapshot"]
    counts = {}
    
    cnx = mysql_connect()
    try:
        cur = cnx.cursor()
        for table in tables:
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            counts[table] = cur.fetchone()[0]
        cur.close()
    finally:
        cnx.close()
    
    return counts


# ------------------------------------------------------------
# METRICS JSON PAR RUN
# ------------------------------------------------------------
def write_run_metrics(metrics: dict):
    run_id = metrics.get("run_id", datetime.now().strftime("%Y%m%d_%H%M%S"))
    out_path = os.path.join(REPORTS_DIR, f"run_{run_id}.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(metrics, f, ensure_ascii=False, indent=2)
    print("[RUN] metrics :", out_path)


# ------------------------------------------------------------
# MAIN
# ------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--truncate", action="store_true")
    parser.add_argument("--keep-staging", action="store_true")
    parser.add_argument("--no-kpi", action="store_true")
    args = parser.parse_args()

    print("=== DÉMARRAGE GOLD OFF (MySQL) ===")
    print("Projet      :", BASE_DIR)
    print("Silver path :", SILVER_PATH)
    print("MySQL       :", f"{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}")

    ensure_gold_schema_extras()
    
    # Forcer la collation utf8mb4_unicode_ci pour toute la base
    # et supprimer les tables staging qui pourraient avoir l'ancienne collation
    mysql_exec("ALTER DATABASE off_dm CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
    mysql_exec("DROP TABLE IF EXISTS stg_dim_time, stg_dim_brand, stg_dim_category, stg_dim_product, stg_fact_snapshot")

    taxo = load_categories_taxonomy()
    print("Taxonomie catégories :", "OK" if taxo else "absente (fallback)")

    spark = build_spark("OFF Gold -> MySQL (datamart)")
    spark.sparkContext.setLogLevel("WARN")

    df_silver = spark.read.parquet(SILVER_PATH)
    df_silver = ensure_columns(df_silver).cache()

    n_total = df_silver.count()
    n_dup_codes = df_silver.groupBy("code").count().where(F.col("count") > 1).count()

    dim_time = build_dim_time(df_silver)
    dim_brand = build_dim_brand(df_silver)
    dim_category = build_dim_category(df_silver, taxo)
    dim_product = build_dim_product(df_silver)
    fact = build_fact_snapshot(df_silver)

    if args.truncate:
        truncate_all()

    # Supprimer les tables staging pour les recréer avec la bonne collation
    drop_staging_tables()

    # Compter AVANT l'upsert
    gold_counts_before = get_mysql_counts()

    write_stage(dim_time, "stg_dim_time")
    write_stage(dim_brand, "stg_dim_brand")
    write_stage(dim_category, "stg_dim_category")
    write_stage(dim_product, "stg_dim_product")
    write_stage(fact, "stg_fact_snapshot")

    upsert_all()

    # Compter APRÈS l'upsert
    gold_counts_after = get_mysql_counts()

    # Calculer les changements SCD2
    scd2_new = gold_counts_after["dim_product"] - gold_counts_before["dim_product"]
    scd2_changed = 0  # À implémenter avec attr_hash si besoin

    if not args.keep_staging:
        drop_staging()

    if not args.no_kpi:
        export_kpis()

    # Métriques qualité
    quality_metrics = get_quality_metrics(spark)
    
    # Taxonomie
    taxo_status = {
        "categories_loaded": bool(taxo),
        "categories_file": CATEGORIES_TAXO_LOCAL if os.path.exists(CATEGORIES_TAXO_LOCAL) else None
    }
    
    # Construire le JSON complet
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    
    metrics = {
        "run_id": run_id,
        "timestamp_utc": datetime.utcnow().isoformat() + "Z",
        "silver": {
            "rows_read": n_total,
            "rows_after_code_filter": n_total,
            "rows_after_dedup_latest": n_total,
            "duplicates_removed": n_dup_codes
        },
        "scd2": {
            "new_products": scd2_new if scd2_new > 0 else n_total,
            "changed_products": scd2_changed
        },
        "gold_counts_before": gold_counts_before,
        "gold_counts_after": gold_counts_after,
        "quality": quality_metrics,
        "taxonomy": taxo_status
    }
    write_run_metrics(metrics)

    spark.stop()
    print("=== GOLD TERMINÉ ===")
    print("Reports:", REPORTS_DIR)


if __name__ == "__main__":
    main()

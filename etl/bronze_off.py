import os
import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, LongType,
    MapType
)


#  fonction pour loguer avec temps écoulé

t0 = time.time()

def log(msg: str) -> None:
    elapsed = time.time() - t0
    print(f"[{elapsed:6.1f}s] {msg}")



# 1. Création de la SparkSession

log("Initialisation de la SparkSession...")

spark = (
    SparkSession.builder
    .appName("OFF Silver")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.default.parallelism", "4")
    .config("spark.driver.memory", "2g")
    .config("spark.driver.maxResultSize", "512m")
    .config("spark.sql.files.maxPartitionBytes", str(64 * 1024 * 1024))
    .config("spark.sql.caseSensitive", "true")
    .getOrCreate()
)




spark.sparkContext.setLogLevel("WARN")
log("Spark opérationnel (Bronze sample).")


# 2. Chemins de base

BASE_DIR = os.path.dirname(os.path.abspath(__file__))          # etl/
BASE_DIR = os.path.dirname(BASE_DIR)                           # projet
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
BRONZE_DIR = os.path.join(BASE_DIR, "data", "bronze")

# On travaille sur le SAMPLE DECOMPRESSE (.jsonl)
RAW_PATH = os.path.join(RAW_DIR, "openfoodfacts_seed_sample_hash.jsonl")

os.makedirs(BRONZE_DIR, exist_ok=True)

log(f"Dossier projet           : {BASE_DIR}")
log(f"Fichier RAW (sample)     : {RAW_PATH}")
log(f"Dossier BRONZE           : {BRONZE_DIR}")


# 3. Vérification de l'existence du fichier RAW sample

if not os.path.exists(RAW_PATH):
    raise FileNotFoundError(
        f"Fichier RAW sample introuvable : {RAW_PATH}\n"
        f">>> Vérifie que tu as bien lancé 'creer_echantillon_off.py' "
        f"puis 'decompresser_echantillon_off.py'."
    )

raw_size_bytes = os.path.getsize(RAW_PATH)
raw_size_gb = raw_size_bytes / (1024 ** 3)
log(f"Taille du RAW sample      : {raw_size_gb:.2f} Go")


# 4. Définition d'un schéma PARTIEL explicite

# On ne garde que les champs utiles pour la suite du TP.
# Tous les autres champs présents dans le JSON sont IGNORÉS.
schema_off = StructType([
    StructField("code",             StringType(),  True),
    StructField("product_name",     StringType(),  True),
    StructField("brands",           StringType(),  True),
    StructField("categories",       StringType(),  True),
    StructField("nutriscore_grade", StringType(),  True),
    StructField("nova_group",       IntegerType(), True),
    StructField("last_modified_t",  LongType(),    True),
    # nutriments = dictionnaire clé/valeur pour reste souple ,StringType
    StructField("nutriments",
                MapType(StringType(), StringType(), True),
                True),
])

log("Schéma explicite défini pour les champs utiles (code, product_name, ...).")


# 5. Lecture du fichier JSONL comme TEXTE

log("Lecture du RAW sample comme fichier TEXTE (une ligne = un JSON)...")

df_text = spark.read.text(RAW_PATH)  # une colonne 'value' contenant chaque ligne

log("Premières lignes brutes (texte JSON) :")
df_text.show(3, truncate=80)


# 6. Parsing JSON : colonnes typées selon le schéma

log("Parsing JSON avec from_json() en utilisant le schéma explicite...")

df_parsed = df_text.select(
    from_json(col("value"), schema_off).alias("data")
)

# On déplie la struct 'data' pour avoir les colonnes à plat
df_bronze = df_parsed.select("data.*")

log("Aperçu du DataFrame BRONZE (colonnes sélectionnées) :")
df_bronze.show(5, truncate=80)

log(f"Nombre de lignes BRONZE   : {df_bronze.count()}")
log(f"Nombre de colonnes BRONZE : {len(df_bronze.columns)}")


# 7. Écriture en Parquet (zone BRONZE)

output_path = os.path.join(BRONZE_DIR, "products_bronze.parquet")

log("Écriture du BRONZE en Parquet...")
df_bronze.write.mode("overwrite").parquet(output_path)

log(" BRONZE TERMINÉ !")
log(f"Parquet disponible dans   : {output_path}")

spark.stop()
log("Spark arrêté proprement.")

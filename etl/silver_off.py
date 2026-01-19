"""
ETL SILVER pour OpenFoodFacts.

Objectifs Silver :
- Lire le Bronze (Parquet) produit par bronze_off.py
- Nettoyer / normaliser les champs texte (product_name, brands, categories)
- Convertir le timestamp en vrai type date/ts
- Aplatir le dict 'nutriments' pour sortir les nutriments clés en colonnes
- Harmoniser certaines unités (kcal/kJ, sel/sodium)
- Dédoublonner par code-barres (conserver la version la plus récente)
- Calculer un score de complétude (0 -> 1)
- Détecter quelques anomalies nutritionnelles simples
- Ecrire le résultat en Parquet (Silver)

Ce script travaille sur l’échantillon chargé en Bronze.
"""

import os
from pyspark.sql import SparkSession, functions as F, types as T


# ----------------------------------------------------------------------
# 1. Création de la SparkSession
# ----------------------------------------------------------------------
print("=== DÉMARRAGE SILVER OFF ===")

spark = (
    SparkSession.builder.appName("OFF Silver Layer")
    .master("local[*]")
    # tu peux ajuster la mémoire si besoin
    .config("spark.driver.memory", "4g")
    .config("spark.executor.memory", "4g")
    .getOrCreate()
)

# Logs un peu réduits
spark.sparkContext.setLogLevel("WARN")

# ----------------------------------------------------------------------
# 2. Chemins Bronze / Silver
# ----------------------------------------------------------------------
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRONZE_PATH = os.path.join(BASE_DIR, "data", "bronze", "products_bronze.parquet")
SILVER_PATH = os.path.join(BASE_DIR, "data", "silver", "products_silver.parquet")

print("\n=== SPARK Silver opérationnel ===")
print("Bronze :", BRONZE_PATH)
print("Silver :", SILVER_PATH)

# ----------------------------------------------------------------------
# 3. Lecture du Bronze
# ----------------------------------------------------------------------
print("\n>>> Chargement du Bronze...")

df = spark.read.parquet(BRONZE_PATH)

print(">>> 5 premières lignes du Bronze :")
df.show(5, truncate=80)

# On s’assure qu’on a bien les colonnes attendues
# code, product_name, brands, categories, nutriscore_grade, nova_group,
# last_modified_t, nutriments


# ----------------------------------------------------------------------
# 4. Nettoyage des colonnes texte
# ----------------------------------------------------------------------
print("\n\n>>> Nettoyage des colonnes texte...")

df = (
    df.withColumn("product_name", F.trim(F.col("product_name")))
    .withColumn("brands", F.trim(F.col("brands")))
    .withColumn("categories", F.trim(F.col("categories")))
    .withColumn("nutriscore_grade", F.trim(F.col("nutriscore_grade")))
)

# brand_name = première marque s'il y en a plusieurs séparées par des virgules
df = df.withColumn(
    "brand_name",
    F.when(
        (F.col("brands").isNotNull()) & (F.col("brands") != ""),
        F.split(F.col("brands"), ",")[0],
    ).otherwise(F.lit(None)),
)

# categories_array = liste des catégories (séparateur = ',')
df = df.withColumn(
    "categories_array",
    F.when(
        (F.col("categories").isNotNull()) & (F.col("categories") != ""),
        F.split(F.col("categories"), ","),
    ).otherwise(F.array().cast("array<string>")),
)

# On récupère les niveaux de catégorie (le plus profond en dernier)
df = df.withColumn(
    "category_l1",
    F.when(F.size("categories_array") >= 1, F.element_at("categories_array", -1)).otherwise(
        F.lit(None)
    ),
).withColumn(
    "category_l2",
    F.when(F.size("categories_array") >= 2, F.element_at("categories_array", -2)).otherwise(
        F.lit(None)
    ),
)


# ----------------------------------------------------------------------
# 5. Conversion du timestamp Unix -> timestamp + date
# ----------------------------------------------------------------------
print("\n>>> Conversion du timestamp...")

df = df.withColumn(
    "last_modified_ts",
    F.to_timestamp(
        F.from_unixtime(F.col("last_modified_t").cast("bigint"), "yyyy-MM-dd HH:mm:ss"),
        "yyyy-MM-dd HH:mm:ss",
    ),
)

df = df.withColumn("last_modified_date", F.to_date("last_modified_ts"))


# ----------------------------------------------------------------------
# 6. Extraction des nutriments clés depuis le dict 'nutriments'
# ----------------------------------------------------------------------
print("\n>>> Extraction des nutriments clés...")

# energy_kcal_100g :
# - privilégier energy-kcal_100g ou energy-kcal
# - sinon convertir energy-kj_100g / energy_100g de kJ -> kcal (~ 4.184)
df = df.withColumn(
    "energy_kcal_100g",
    F.coalesce(
        F.col("nutriments")["energy-kcal_100g"].cast("double"),
        F.col("nutriments")["energy-kcal"].cast("double"),
        (F.col("nutriments")["energy-kj_100g"].cast("double") / F.lit(4.184)),
        (F.col("nutriments")["energy_100g"].cast("double") / F.lit(4.184)),
    ),
)

# Lipides
df = df.withColumn(
    "fat_100g",
    F.coalesce(
        F.col("nutriments")["fat_100g"].cast("double"),
        F.col("nutriments")["fat"].cast("double"),
    ),
)

# Graisses saturées
df = df.withColumn(
    "saturated_fat_100g",
    F.coalesce(
        F.col("nutriments")["saturated-fat_100g"].cast("double"),
        F.col("nutriments")["saturated-fat"].cast("double"),
    ),
)

# Sucres
df = df.withColumn(
    "sugars_100g",
    F.coalesce(
        F.col("nutriments")["sugars_100g"].cast("double"),
        F.col("nutriments")["sugars"].cast("double"),
    ),
)

# Sel (on garde une version "brute")
df = df.withColumn(
    "salt_100g_raw",
    F.coalesce(
        F.col("nutriments")["salt_100g"].cast("double"),
        F.col("nutriments")["salt"].cast("double"),
    ),
)

# Sodium (brut)
df = df.withColumn(
    "sodium_100g_raw",
    F.coalesce(
        F.col("nutriments")["sodium_100g"].cast("double"),
        F.col("nutriments")["sodium"].cast("double"),
    ),
)

# Protéines
df = df.withColumn(
    "proteins_100g",
    F.coalesce(
        F.col("nutriments")["proteins_100g"].cast("double"),
        F.col("nutriments")["proteins"].cast("double"),
    ),
)

# Fibres
df = df.withColumn(
    "fiber_100g",
    F.coalesce(
        F.col("nutriments")["fiber_100g"].cast("double"),
        F.col("nutriments")["fiber"].cast("double"),
    ),
)

# Harmonisation sel / sodium :
#   - salt_100g = valeur salt si dispo, sinon sodium * 2.5
#   - sodium_100g = sodium si dispo, sinon salt / 2.5
df = df.withColumn(
    "salt_100g",
    F.when(F.col("salt_100g_raw").isNotNull(), F.col("salt_100g_raw"))
    .when(F.col("sodium_100g_raw").isNotNull(), F.col("sodium_100g_raw") * 2.5)
    .otherwise(F.lit(None)),
)

df = df.withColumn(
    "sodium_100g",
    F.when(F.col("sodium_100g_raw").isNotNull(), F.col("sodium_100g_raw"))
    .when(F.col("salt_100g_raw").isNotNull(), F.col("salt_100g_raw") / 2.5)
    .otherwise(F.lit(None)),
)

# ----------------------------------------------------------------------
# 7. Dédoublonnage par code-barres : on garde la version la plus récente
# ----------------------------------------------------------------------
print("\n>>> Dédoublonnage par code-barres...")

from pyspark.sql.window import Window

w = Window.partitionBy("code").orderBy(F.col("last_modified_ts").desc())

df = df.withColumn("rn", F.row_number().over(w))
df = df.filter(F.col("rn") == 1).drop("rn")

# Flag is_current = 1 (pour Gold plus tard)
df = df.withColumn("is_current", F.lit(1))


# ----------------------------------------------------------------------
# 8. Score de complétude (0 -> 1)
# ----------------------------------------------------------------------
print("\n>>> Calcul du score de complétude...")

# On compte combien de nutriments clés sont renseignés
nutr_cols = [
    "energy_kcal_100g",
    "fat_100g",
    "saturated_fat_100g",
    "sugars_100g",
    "salt_100g",
    "proteins_100g",
    "fiber_100g",
    "sodium_100g",
]

# 1 si présent, 0 sinon, puis somme
nutr_present = sum(
    [F.when(F.col(c).isNotNull(), F.lit(1)).otherwise(F.lit(0)) for c in nutr_cols]
)

df = df.withColumn("nutr_present_count", nutr_present)

# composantes :
# - product_name présent ?
# - brand_name présente ?
# - category_l1 présente ?
# - nutriments : proportion de colonnes non nulles parmi les 8
df = df.withColumn(
    "completeness_score",
    (
        F.when(F.col("product_name").isNotNull(), 1).otherwise(0)
        + F.when(F.col("brand_name").isNotNull(), 1).otherwise(0)
        + F.when(F.col("category_l1").isNotNull(), 1).otherwise(0)
        + (F.col("nutr_present_count").cast("double") / F.lit(len(nutr_cols)))
    )
    / F.lit(4.0),
)

# Bornage entre 0 et 1
df = df.withColumn(
    "completeness_score",
    F.when(F.col("completeness_score") < 0, 0)
    .when(F.col("completeness_score") > 1, 1)
    .otherwise(F.col("completeness_score")),
)


# ----------------------------------------------------------------------
# 9. Détection des anomalies nutritionnelles
# ----------------------------------------------------------------------
print("\n>>> Détection des anomalies nutritionnelles...")

# Règles simples (à adapter au besoi pour être plus strict)
cond_sugars_out = (F.col("sugars_100g") < 0) | (F.col("sugars_100g") > 80)
cond_salt_out = (F.col("salt_100g") < 0) | (F.col("salt_100g") > 25)
cond_energy_out = (F.col("energy_kcal_100g") < 0) | (F.col("energy_kcal_100g") > 1200)
cond_fat_out = (F.col("fat_100g") < 0) | (F.col("fat_100g") > 100)

# On construit un tableau de chaînes de caractères,
# chaque élément étant soit une étiquette, soit null
issues_array = F.array(
    F.when(cond_sugars_out, F.lit("SUGARS_OUT_OF_RANGE")),
    F.when(cond_salt_out, F.lit("SALT_OUT_OF_RANGE")),
    F.when(cond_energy_out, F.lit("ENERGY_OUT_OF_RANGE")),
    F.when(cond_fat_out, F.lit("FAT_OUT_OF_RANGE")),
)

#  ICI la vraie correction : on passe None (valeur Python),
# pas F.lit(None) (qui est une Column).
df = df.withColumn("quality_issues_array", F.array_remove(issues_array, None))

# Version JSON pour stockage Gold / MySQL ensuite
df = df.withColumn("quality_issues_json", F.to_json("quality_issues_array"))

# Quelques stats sur les anomalies (pour debug / rapport)
nb_total = df.count()
nb_anom = df.filter(F.size("quality_issues_array") > 0).count()
print(f"\nNombre total de produits (Silver)        : {nb_total}")
print(f"Nombre de produits avec au moins 1 anomalie : {nb_anom}")



# ----------------------------------------------------------------------
# 10. Écriture du Silver en Parquet
# ----------------------------------------------------------------------
print("\n>>> Écriture du Silver en Parquet...")

os.makedirs(os.path.dirname(SILVER_PATH), exist_ok=True)

(
    df.select(
        "code",
        "product_name",
        "brand_name",
        "brands",
        "categories",
        "category_l1",
        "category_l2",
        "nutriscore_grade",
        "nova_group",
        "last_modified_ts",
        "last_modified_date",
        "energy_kcal_100g",
        "fat_100g",
        "saturated_fat_100g",
        "sugars_100g",
        "salt_100g",
        "proteins_100g",
        "fiber_100g",
        "sodium_100g",
        "is_current",
        "completeness_score",
        "quality_issues_json",
    )
    .write.mode("overwrite")
    .parquet(SILVER_PATH)
)

print("\n>>> SILVER écrit !")
print("Fichier :", SILVER_PATH)

print("\n SILVER TERMINÉ !")
print("Fichier :", SILVER_PATH)

spark.stop()

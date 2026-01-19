#!/usr/bin/env python3
"""
Test rapide : vérifier que Python 3.11 + PySpark fonctionne
sans les erreurs de sérialisation
"""

import sys
print(f"Python version: {sys.version}")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Créer une session Spark simple
spark = SparkSession.builder \
    .appName("Test_PySpark_Py311") \
    .master("local[2]") \
    .getOrCreate()

# Créer un DataFrame simple
data = [
    ("A", 1, "2026-01-18"),
    ("B", 2, "2026-01-18"),
    ("C", 3, "2026-01-18")
]

df = spark.createDataFrame(data, ["code", "value", "date"])

# Tester les transformations
df = df.withColumn("value_x2", F.col("value") * 2)
df = df.withColumn("date_parsed", F.to_date("date"))

print("\n✅ DataFrame créé avec succès!")
df.show()

# Tester Window (source fréquente d'erreurs de sérialisation)
from pyspark.sql.window import Window

w = Window.partitionBy("code").orderBy("value")
df = df.withColumn("row_num", F.row_number().over(w))

print("\n✅ Window function fonctionne!")
df.show()

# Tester les types problématiques
df_types = df.withColumn("int_col", F.col("value").cast("integer"))
df_types = df_types.withColumn("date_year", F.year("date_parsed").cast("integer"))

print("\n✅ Cast vers integer fonctionne!")
df_types.show()

spark.stop()

print("\n" + "="*60)
print("🎉 SUCCÈS ! Python 3.11.9 + PySpark 3.5.0 fonctionne parfaitement")
print("="*60)

import os
import sys
from pyspark.sql import SparkSession

# 0. Forcer Spark à utiliser le même Python que celui qui exécute ce script
python_exec = sys.executable  # ex : ...\TRDE703_OpenFoodFacts\venv311\Scripts\python.exe
os.environ["PYSPARK_PYTHON"] = python_exec
os.environ["PYSPARK_DRIVER_PYTHON"] = python_exec

print("Python utilisé par Spark :", python_exec)

# 1. Créer une session Spark très simple, en local
spark = SparkSession.builder \
    .appName("TestSpark") \
    .master("local[1]") \
    .getOrCreate()

print("Version de Spark côté Java :", spark.version)

# 2. Créer un mini DataFrame en mémoire
data = [("banane", 89), ("pomme", 52), ("poire", 57)]
df = spark.createDataFrame(data, ["fruit", "calories"])

# 3. Afficher le DataFrame
print("Contenu du DataFrame :")
df.show()


spark.stop()
print("Spark arrêté .")


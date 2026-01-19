import os
import requests


OFF_EXPORT_URL = "https://static.openfoodfacts.org/data/openfoodfacts-products.jsonl.gz"

# 2. Dossier de destination : data/raw/

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
os.makedirs(RAW_DIR, exist_ok=True)

OUTPUT_FILENAME = "openfoodfacts_seed.jsonl.gz"
OUTPUT_PATH = os.path.join(RAW_DIR, OUTPUT_FILENAME)

print("Dossier projet :", BASE_DIR)
print("Dossier RAW    :", RAW_DIR)
print("Fichier cible  :", OUTPUT_PATH)
print("Téléchargement depuis :", OFF_EXPORT_URL)

# 3. Téléchargement streaming optimisé pour gros les fichiers

response = requests.get(OFF_EXPORT_URL, stream=True)
response.raise_for_status()  # erreur si HTTP != 200

chunk_size = 1024 * 1024  # 1 Mo
downloaded = 0

with open(OUTPUT_PATH, "wb") as f:
    for chunk in response.iter_content(chunk_size=chunk_size):
        if chunk:
            f.write(chunk)
            downloaded += len(chunk)
            print(f"Téléchargé : {downloaded / (1024 * 1024):.2f} Mo", end="\r")

print("\n Téléchargement terminé.")
print("Fichier RAW disponible dans :", OUTPUT_PATH)

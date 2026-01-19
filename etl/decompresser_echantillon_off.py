import os
import gzip
import time

# 1) Localiser les fichiers dans data/raw
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")

FICHIER_SAMPLE_GZ = os.path.join(RAW_DIR, "openfoodfacts_seed_sample_hash.jsonl.gz")
FICHIER_SAMPLE_JSONL = os.path.join(RAW_DIR, "openfoodfacts_seed_sample_hash.jsonl")

print(f"Dossier projet : {BASE_DIR}")
print(f"Dossier RAW    : {RAW_DIR}")
print(f"Source (.gz)   : {FICHIER_SAMPLE_GZ}")
print(f"Cible (.jsonl) : {FICHIER_SAMPLE_JSONL}")
print()

if not os.path.exists(FICHIER_SAMPLE_GZ):
    print(" ERREUR : le fichier échantillon compressé n'existe pas.")
    print("   Lance d'abord : python etl/creer_echantillon_off.py")
    raise SystemExit(1)

print(" Décompression en cours")
debut = time.time()
nb_lignes = 0

# Lecture gzip, écriture texte
with gzip.open(FICHIER_SAMPLE_GZ, mode="rt", encoding="utf-8") as f_in, \
     open(FICHIER_SAMPLE_JSONL, mode="w", encoding="utf-8") as f_out:

    for ligne in f_in:
        f_out.write(ligne)
        nb_lignes += 1
        if nb_lignes % 10_000 == 0:
            ecoule = time.time() - debut
            print(f"   {nb_lignes:,} lignes décompressées... ({ecoule:.1f} s)")

duree = time.time() - debut
taille_octets = os.path.getsize(FICHIER_SAMPLE_JSONL)
taille_mo = taille_octets / (1024 * 1024)

print()
print(" DÉCOMPRESSION TERMINÉE !")
print(f"   Fichier texte : {FICHIER_SAMPLE_JSONL}")
print(f"   Lignes        : {nb_lignes:,}")
print(f"   Taille        : {taille_mo:.2f} Mo")
print(f"   Durée         : {duree:.1f} secondes")
print()


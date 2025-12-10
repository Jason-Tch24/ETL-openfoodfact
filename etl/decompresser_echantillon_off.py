import os
import gzip
import time

# 1. Paramètres de l'échantillon


# Nombre MAX de lignes à copier dans l'échantillon
MAX_LIGNES = 100_000  

# 2. Construction des chemins


# __file__ = chemin du script en cours (etl/creer_echantillon_off.py)
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Dossier data/raw 
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")

# Fichier RAW d'origine téléchargé
FICHIER_RAW_COMPLET = os.path.join(RAW_DIR, "openfoodfacts_seed.jsonl.gz")

# Nouveau fichier RAW échantillon 
FICHIER_RAW_SAMPLE = os.path.join(RAW_DIR, "openfoodfacts_seed_sample.jsonl.gz")


# 3. Vérifications de base


print(f"Dossier projet : {BASE_DIR}")
print(f"Dossier RAW    : {RAW_DIR}")
print(f"Fichier source : {FICHIER_RAW_COMPLET}")
print(f"Fichier cible  : {FICHIER_RAW_SAMPLE}")
print()

if not os.path.exists(FICHIER_RAW_COMPLET):
    print(" ERREUR : Le fichier RAW complet n'existe pas.")
    print("   Attendu :", FICHIER_RAW_COMPLET)
    print("   Vérifie que tu as bien téléchargé et renommé le fichier.")
    raise SystemExit(1)


# 4. Copier ligne par ligne


print(f"On va copier au maximum {MAX_LIGNES:,} lignes")
print(f"    depuis : {os.path.basename(FICHIER_RAW_COMPLET)}")
print(f"    vers   : {os.path.basename(FICHIER_RAW_SAMPLE)}")
print()
print(" Début de la copie ")
print()

debut = time.time()
nb_lignes = 0

# gzip.open en mode "rt" = read text (lecture texte, UTF-8)
with gzip.open(FICHIER_RAW_COMPLET, mode="rt", encoding="utf-8") as f_in, \
     gzip.open(FICHIER_RAW_SAMPLE, mode="wt", encoding="utf-8") as f_out:

    for ligne in f_in:
        f_out.write(ligne)
        nb_lignes += 1

        # Afficher un petit message tous les 10 000 lignes
        if nb_lignes % 10_000 == 0:
            ecoule = time.time() - debut
            print(f"   {nb_lignes:,} lignes copiées... ({ecoule:.1f} s écoulées)")

        
        if nb_lignes >= MAX_LIGNES:
            break

duree = time.time() - debut

# Taille du fichier final
taille_octets = os.path.getsize(FICHIER_RAW_SAMPLE)
taille_mo = taille_octets / (1024 * 1024)

print()
print(" ÉCHANTILLON CRÉÉ AVEC SUCCÈS ")
print(f"   Fichier : {FICHIER_RAW_SAMPLE}")
print(f"   Lignes  : {nb_lignes:,}")
print(f"   Taille  : {taille_mo:.2f} Mo")
print(f"   Durée   : {duree:.1f} secondes")
print()

import os
import gzip
import time
import zlib

# ----------------------------
# Paramètres d'échantillonnage
# ----------------------------
SAMPLE_MODULO = 50         # ≈ 2% (1/50)
SAMPLE_REMAINDER = 0       # on garde les lignes dont hash % modulo == remainder
MAX_LINES_OUT = 100000     # stop dès qu'on a écrit 100k lignes

# ----------------------------
# Chemins
# ----------------------------
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
os.makedirs(RAW_DIR, exist_ok=True)

SRC_GZ = os.path.join(RAW_DIR, "openfoodfacts_seed.jsonl.gz")
OUT_GZ = os.path.join(RAW_DIR, "openfoodfacts_seed_sample_hash.jsonl.gz")

print("Dossier projet :", BASE_DIR)
print("Dossier RAW    :", RAW_DIR)
print("Source (.gz)   :", SRC_GZ)
print("Cible (.gz)    :", OUT_GZ)
print("\nParamètres :")
print("  SAMPLE_MODULO    =", SAMPLE_MODULO)
print("  SAMPLE_REMAINDER =", SAMPLE_REMAINDER)
print("  MAX_LINES_OUT    =", MAX_LINES_OUT)
print()

if not os.path.exists(SRC_GZ):
    raise FileNotFoundError(f"Fichier source introuvable : {SRC_GZ}")

t0 = time.time()
lines_in = 0
lines_out = 0
lines_empty = 0

# Lecture gzip en texte, écriture gzip en texte
with gzip.open(SRC_GZ, "rt", encoding="utf-8", errors="ignore") as fin, \
     gzip.open(OUT_GZ, "wt", encoding="utf-8") as fout:

    for raw_line in fin:
        lines_in += 1

        line = raw_line.strip()
        if not line:
            lines_empty += 1
            continue

        # Hash rapide sur la ligne brute (pas de json.loads)
        h = zlib.crc32(line.encode("utf-8"))

        if (h % SAMPLE_MODULO) == SAMPLE_REMAINDER:
            fout.write(line + "\n")
            lines_out += 1

            if lines_out >= MAX_LINES_OUT:
                break

        # Log de progression toutes les 200k lignes lues
        if lines_in % 200_000 == 0:
            dt = time.time() - t0
            print(f"{lines_in:,} lignes lues, {lines_out:,} gardées... ({dt:.1f} s)")

t1 = time.time()
print("\nTerminé.")
print("  Lignes lues           :", f"{lines_in:,}")
print("  Lignes gardées        :", f"{lines_out:,}")
print("  Lignes vides          :", f"{lines_empty:,}")
print("  Durée                 :", f"{(t1 - t0):.1f} s")
print("\nFichier créé :", OUT_GZ)


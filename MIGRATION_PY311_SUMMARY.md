# Migration Python 3.11.9 - Résumé des modifications

**Date** : 18 janvier 2026  
**Objectif** : Résoudre les erreurs de sérialisation PySpark avec Python 3.14

## 🎯 Problème initial

Python 3.14 était incompatible avec PySpark 3.5.0, causant :
```
PicklingError: RecursionError: Stack overflow in comparison
```

## ✅ Actions réalisées

### 1. Installation Python 3.11.9
```bash
conda create -n etl-off-py311 python=3.11.9 -y
conda activate etl-off-py311
pip install pyspark==3.5.0 pyyaml mysql-connector-python pandas
```

### 2. Corrections des types de données incompatibles

**Problème** : PySpark générait des types `BYTE`/`TINYINT`/`SMALLINT` incompatibles avec MySQL

**Fichiers modifiés** :
- `etl/gold_off.py` :
  - `build_dim_time()` : tous les `.cast("tinyint")` → `.cast("integer")`
  - `build_dim_category()` : `.cast("tinyint")` → `.cast("integer")`
  - `build_dim_product()` : `.cast("tinyint")` → `.cast("integer")`

### 3. Mise à jour du schéma MySQL DDL

**Fichier** : `sql/01_ddl_off_dm.sql`

**Modifications** :
```sql
-- Table dim_time : ajout des colonnes day et iso_week
CREATE TABLE dim_time (
  time_sk INT AUTO_INCREMENT PRIMARY KEY,
  date DATE NOT NULL,
  year INT NOT NULL,
  month INT NOT NULL,
  day INT NOT NULL,           -- ✅ AJOUTÉ
  week INT NOT NULL,
  iso_week INT NOT NULL,      -- ✅ AJOUTÉ
  UNIQUE KEY uq_dim_time_date (date)
);

-- Table dim_category : passage de SK à codes
CREATE TABLE dim_category (
  category_sk INT AUTO_INCREMENT PRIMARY KEY,
  category_code VARCHAR(255) NOT NULL,        -- ✅ MODIFIÉ (était category_name)
  category_name_fr VARCHAR(512) NULL,         -- ✅ AJOUTÉ
  level INT NULL,
  parent_category_code VARCHAR(255) NULL,     -- ✅ MODIFIÉ (était parent_category_sk)
  UNIQUE KEY uq_dim_category_code (category_code)
);

-- Table dim_product : passage de SK à codes/noms
CREATE TABLE dim_product (
  product_sk INT AUTO_INCREMENT PRIMARY KEY,
  code VARCHAR(64) NOT NULL,
  product_name VARCHAR(512) NULL,
  brand_name VARCHAR(255) NULL,               -- ✅ MODIFIÉ (était brand_sk)
  primary_category_code VARCHAR(255) NULL,    -- ✅ MODIFIÉ (était primary_category_sk)
  effective_from DATE NULL,
  effective_to DATE NULL,
  is_current INT NOT NULL DEFAULT 1,          -- ✅ MODIFIÉ (était TINYINT)
  attr_hash CHAR(32) NULL,
  KEY idx_dim_product_code (code),
  KEY idx_dim_product_brand (brand_name),
  KEY idx_dim_product_category (primary_category_code),
  KEY idx_dim_product_code_current (code, is_current)
);
```

### 4. Mise à jour des requêtes DML

**Fichier** : `sql/02_dml_upsert_gold.sql`

**Modifications** :
- Ajout colonnes `day` et `iso_week` dans INSERT dim_time
- Passage de `category_name` → `category_code`, `category_name_fr`
- Passage de `parent_category_sk` → `parent_category_code`
- Passage de `brand_sk` → `brand_name`
- Passage de `primary_category_sk` → `primary_category_code`
- Suppression des jointures avec clés étrangères (utilisation directe des codes)

### 5. Corrections upsert_all() dans gold_off.py

**Modifications** :
```python
# Suppression des jointures complexes avec parent_category_sk
# Utilisation directe des codes au lieu des SK
INSERT INTO dim_category (category_code, category_name_fr, level, parent_category_code)
SELECT s.category_code, s.category_name_fr, s.level, s.parent_category_code
FROM stg_dim_category s

# Suppression UPDATE complexe avec jointures
# Insertion directe avec codes
INSERT INTO dim_product (code, product_name, brand_name, primary_category_code, ...)
SELECT s.code, s.product_name, s.brand_name, s.primary_category_code, ...
FROM stg_dim_product s
```

### 6. Résolution problème de collation MySQL

**Problème** : Conflit entre `utf8mb4_0900_ai_ci` (tables staging PySpark) et `utf8mb4_unicode_ci` (tables finales)

**Solutions implémentées** :
1. Ajout `ALTER DATABASE off_dm CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci` au démarrage
2. Fonction `drop_staging_tables()` pour supprimer/recréer les tables staging avec la bonne collation
3. Ajout `COLLATE utf8mb4_unicode_ci` dans les comparaisons SQL critiques

### 7. Corrections dans le code Python gold_off.py

**Ajouts de fonctions** :
- `drop_staging_tables()` : Supprime les tables staging avant recréation
- Appel de cette fonction dans `main()` avant `write_stage()`

**Modification taxonomie** :
- Chemin corrigé : `BASE_DIR/data/raw/taxonomies/categories.json`
- Téléchargement du fichier valide (4.3 MB JSON) depuis OpenFoodFacts

**Modifications SQL dynamiques** :
- Ajout `COLLATE utf8mb4_unicode_ci` sur les comparaisons de chaînes
- Suppression des références à `parent_category_sk`, `brand_sk`, `primary_category_sk`

## 📊 État final

### Environnement
- ✅ Python 3.11.9 dans conda env `etl-off-py311`
- ✅ PySpark 3.5.0 compatible
- ✅ Packages installés : pyyaml, mysql-connector-python, pandas

### Fichiers modifiés
1. `etl/gold_off.py` (731 lignes, +93 ajoutés)
2. `sql/01_ddl_off_dm.sql` (schéma simplifié avec codes)
3. `sql/02_dml_upsert_gold.sql` (requêtes adaptées)

### Architecture simplifiée
- **Avant** : Relations complexes avec clés étrangères SK
- **Après** : Relations dénormalisées avec codes/noms directs
- **Avantage** : Plus simple, plus rapide, évite les jointures multiples

## 🚀 Commande d'exécution

```bash
# Activer l'environnement Python 3.11.9
conda activate etl-off-py311

# Exécuter le script Gold
python etl/gold_off.py

# Ou depuis le venv (si recréé avec Python 3.11)
.venv/bin/python etl/gold_off.py
```

## 📝 Notes importantes

1. **Ne plus utiliser Python 3.14** pour ce projet (incompatible PySpark)
2. **Collation MySQL** : Toujours utiliser `utf8mb4_unicode_ci` pour éviter les conflits
3. **Tables staging** : Supprimées et recréées à chaque run pour forcer la bonne collation
4. **Taxonomie** : Fichier `categories.json` (4.3 MB) valide téléchargé

## 🔄 Prochaines étapes

1. ✅ Tester l'exécution complète de `gold_off.py`
2. ⏳ Vérifier la génération du JSON complet avec toutes les sections
3. ⏳ Valider les métriques qualité dans le JSON
4. ⏳ Confirmer que `categories_loaded: true` dans le JSON
5. ⏳ Documenter la preuve SCD2 (2 runs + modification)
6. ⏳ Créer le test de déduplication avec duplicates synthétiques

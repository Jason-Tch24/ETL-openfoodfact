# 📊 Qualité des Données - Implémentation Réelle

## Projet TRDE703 - OpenFoodFacts ETL
**Date**: 19 janvier 2026  
**Étudiant**: OBIANG ABAGHA Presley, M1  
**Contexte**: Architecture Medallion (Bronze → Silver → Gold)

---

## 🎯 Vue d'Ensemble

Ce document décrit **l'implémentation RÉELLE** de la qualité des données dans le projet ETL OpenFoodFacts, telle qu'elle est codée dans les scripts Python et SQL.

**Principes appliqués** (selon cours TRDE703) :
- ✅ **6 dimensions de qualité** : Unicité, Complétude, Conformité, Exactitude, Cohérence, Fraîcheur
- ✅ **Détection automatisée** : Règles implémentées dans le code ETL
- ✅ **Métriques mesurables** : Scores calculés et stockés
- ✅ **Traçabilité** : Anomalies conservées en JSON

---

## 📋 Règles de Qualité Implémentées

### 1. UNICITÉ (Uniqueness)

#### U01: Unicité du code produit
**Localisation**: `etl/silver_off.py` lignes 222-229  
**Implémentation**:
```python
# Dédoublonnage par code-barres : on garde la version la plus récente
from pyspark.sql.window import Window

w = Window.partitionBy("code").orderBy(F.col("last_modified_ts").desc())
df = df.withColumn("rn", F.row_number().over(w))
df = df.filter(F.col("rn") == 1).drop("rn")
```

**Logique**:
- Partition par `code` (code-barres EAN)
- Tri décroissant par `last_modified_ts`
- Conservation de la ligne la plus récente (row_number = 1)

**Dimension**: Unicité  
**Sévérité**: CRITICAL  
**Taux cible**: 100%

---

### 2. COMPLÉTUDE (Completeness)

#### C01: Score de complétude global
**Localisation**: `etl/silver_off.py` lignes 235-275  
**Implémentation**:
```python
# Calcul sur 4 composantes (pondération égale)
completeness_score = (
    [product_name présent ? 1 : 0] +
    [brand_name présent ? 1 : 0] +
    [category_l1 présent ? 1 : 0] +
    [nutriments_présents / 8]
) / 4.0
```

**Détail des composantes**:

1. **Champs métier** (3/4 du score) :
   - `product_name` : Nom du produit (0 ou 1)
   - `brand_name` : Marque du produit (0 ou 1)
   - `category_l1` : Catégorie principale (0 ou 1)

2. **Nutriments** (1/4 du score) :
   - 8 colonnes surveillées :
     - `energy_kcal_100g`
     - `fat_100g`
     - `saturated_fat_100g`
     - `sugars_100g`
     - `salt_100g`
     - `proteins_100g`
     - `fiber_100g`
     - `sodium_100g`
   - Score = (nb colonnes non nulles) / 8

**Formule finale**:
```
completeness_score = SUM(présences) / 4
où: présences ∈ [0, 1] pour chaque composante
résultat borné à [0.0, 1.0]
```

**Dimension**: Complétude  
**Sévérité**: MAJOR  
**Taux cible**: ≥ 0.70 (70%)  
**Interprétation**:
- 1.0 = Produit complètement renseigné
- 0.75 = 3 composantes sur 4 complètes
- 0.50 = Moitié des informations manquantes
- 0.25 = Très incomplet
- 0.0 = Produit vide

**Stockage**: Colonne `completeness_score` (DOUBLE) dans Silver et Gold

---

### 3. CONFORMITÉ (Conformity)

#### CF01: Normalisation des codes
**Localisation**: `etl/silver_off.py` lignes 74-105  
**Implémentation**:
```python
# Nettoyage des champs texte (trim)
df = df.withColumn("product_name", F.trim(F.col("product_name")))
df = df.withColumn("brands", F.trim(F.col("brands")))
df = df.withColumn("categories", F.trim(F.col("categories")))
df = df.withColumn("nutriscore_grade", F.trim(F.col("nutriscore_grade")))
```

**Dimension**: Conformité  
**Sévérité**: MINOR  
**Règle**: Suppression espaces début/fin

#### CF02: Extraction brand_name
**Localisation**: `etl/silver_off.py` lignes 78-84  
**Implémentation**:
```python
# brand_name = première marque si multiples séparées par ","
df = df.withColumn(
    "brand_name",
    F.when(
        (F.col("brands").isNotNull()) & (F.col("brands") != ""),
        F.split(F.col("brands"), ",")[0],
    ).otherwise(F.lit(None)),
)
```

**Dimension**: Conformité  
**Sévérité**: MAJOR  
**Règle**: Extraction 1ère marque depuis champ multi-valué

#### CF03: Parsing catégories
**Localisation**: `etl/silver_off.py` lignes 87-105  
**Implémentation**:
```python
# Extraction niveaux de catégories (L1 = plus profonde, L2 = parent)
df = df.withColumn(
    "categories_array",
    F.when(..., F.split(F.col("categories"), ","))
    .otherwise(F.array().cast("array<string>"))
)

df = df.withColumn(
    "category_l1",
    F.when(F.size("categories_array") >= 1, F.element_at("categories_array", -1))
    .otherwise(F.lit(None))
)

df = df.withColumn(
    "category_l2",
    F.when(F.size("categories_array") >= 2, F.element_at("categories_array", -2))
    .otherwise(F.lit(None))
)
```

**Dimension**: Conformité  
**Sévérité**: MAJOR  
**Règle**: Hiérarchie catégories (dernier élément = plus profond)

---

### 4. EXACTITUDE (Accuracy)

#### E01: Bornes énergie
**Localisation**: `etl/silver_off.py` ligne 296  
**Implémentation**:
```python
cond_energy_out = (F.col("energy_kcal_100g") < 0) | (F.col("energy_kcal_100g") > 1200)
```

**Dimension**: Exactitude  
**Sévérité**: MAJOR  
**Borne inférieure**: 0 kcal/100g  
**Borne supérieure**: 1200 kcal/100g  
**Justification**: 
- Minimum = eau (0 kcal)
- Maximum = huiles pures (~900 kcal), marge pour exceptions
- Au-delà = erreur de saisie probable

**Anomalie**: `ENERGY_OUT_OF_RANGE`

#### E02: Bornes sucres
**Localisation**: `etl/silver_off.py` ligne 294  
**Implémentation**:
```python
cond_sugars_out = (F.col("sugars_100g") < 0) | (F.col("sugars_100g") > 80)
```

**Dimension**: Exactitude  
**Sévérité**: MAJOR  
**Borne inférieure**: 0 g/100g  
**Borne supérieure**: 80 g/100g  
**Justification**:
- Maximum = bonbons purs sucre (~100g), seuil conservateur à 80g
- Négatif impossible physiquement

**Anomalie**: `SUGARS_OUT_OF_RANGE`

#### E03: Bornes sel
**Localisation**: `etl/silver_off.py` ligne 295  
**Implémentation**:
```python
cond_salt_out = (F.col("salt_100g") < 0) | (F.col("salt_100g") > 25)
```

**Dimension**: Exactitude  
**Sévérité**: MAJOR  
**Borne inférieure**: 0 g/100g  
**Borne supérieure**: 25 g/100g  
**Justification**:
- Maximum = sel pur = ~100g, produits très salés ~10-15g
- Seuil à 25g pour capturer erreurs tout en tolérant exceptions

**Anomalie**: `SALT_OUT_OF_RANGE`

#### E04: Bornes graisses
**Localisation**: `etl/silver_off.py` ligne 297  
**Implémentation**:
```python
cond_fat_out = (F.col("fat_100g") < 0) | (F.col("fat_100g") > 100)
```

**Dimension**: Exactitude  
**Sévérité**: MAJOR  
**Borne inférieure**: 0 g/100g  
**Borne supérieure**: 100 g/100g  
**Justification**:
- Maximum physique = huile pure = 100g/100g
- Au-delà = impossible ou erreur

**Anomalie**: `FAT_OUT_OF_RANGE`

---

### 5. COHÉRENCE (Consistency)

#### CO01: Harmonisation sel/sodium
**Localisation**: `etl/silver_off.py` lignes 203-217  
**Implémentation**:
```python
# salt_100g = valeur salt si dispo, sinon sodium * 2.5
df = df.withColumn(
    "salt_100g",
    F.when(F.col("salt_100g_raw").isNotNull(), F.col("salt_100g_raw"))
    .when(F.col("sodium_100g_raw").isNotNull(), F.col("sodium_100g_raw") * 2.5)
    .otherwise(F.lit(None)),
)

# sodium_100g = sodium si dispo, sinon salt / 2.5
df = df.withColumn(
    "sodium_100g",
    F.when(F.col("sodium_100g_raw").isNotNull(), F.col("sodium_100g_raw"))
    .when(F.col("salt_100g_raw").isNotNull(), F.col("salt_100g_raw") / 2.5)
    .otherwise(F.lit(None)),
)
```

**Dimension**: Cohérence  
**Sévérité**: MAJOR  
**Formule chimique**: 
- 1g sel (NaCl) = 0.4g sodium (Na)
- 1g sodium = 2.5g sel
- Conversion bidirectionnelle pour garantir cohérence

#### CO02: Harmonisation énergie kcal/kJ
**Localisation**: `etl/silver_off.py` lignes 130-143  
**Implémentation**:
```python
df = df.withColumn(
    "energy_kcal_100g",
    F.coalesce(
        F.col("nutriments")["energy-kcal_100g"].cast("double"),
        F.col("nutriments")["energy-kcal"].cast("double"),
        (F.col("nutriments")["energy-kj_100g"].cast("double") / F.lit(4.184)),
        (F.col("nutriments")["energy_100g"].cast("double") / F.lit(4.184)),
    ),
)
```

**Dimension**: Cohérence  
**Sévérité**: MAJOR  
**Formule physique**: 1 kcal = 4.184 kJ  
**Priorité**:
1. energy-kcal_100g (si présent)
2. energy-kcal
3. energy-kj_100g / 4.184
4. energy_100g / 4.184

---

### 6. FRAÎCHEUR (Timeliness)

#### F01: Conservation date de modification
**Localisation**: `etl/silver_off.py` lignes 110-122  
**Implémentation**:
```python
# Conversion timestamp Unix → date
df = df.withColumn(
    "last_modified_ts",
    F.to_timestamp(
        F.from_unixtime(F.col("last_modified_t").cast("bigint"), "yyyy-MM-dd HH:mm:ss"),
        "yyyy-MM-dd HH:mm:ss",
    ),
)

df = df.withColumn("last_modified_date", F.to_date("last_modified_ts"))
```

**Dimension**: Fraîcheur  
**Sévérité**: MINOR  
**Règle**: Traçabilité des modifications OpenFoodFacts  
**Utilité**: SCD Type 2 dans Gold (gestion historique)

---

## 💾 Stockage des Anomalies

### Format JSON dans Silver/Gold

**Localisation**: `etl/silver_off.py` lignes 299-311  
**Implémentation**:
```python
# Construction tableau anomalies
issues_array = F.array(
    F.when(cond_sugars_out, F.lit("SUGARS_OUT_OF_RANGE")),
    F.when(cond_salt_out, F.lit("SALT_OUT_OF_RANGE")),
    F.when(cond_energy_out, F.lit("ENERGY_OUT_OF_RANGE")),
    F.when(cond_fat_out, F.lit("FAT_OUT_OF_RANGE")),
)

# Suppression des nulls
df = df.withColumn("quality_issues_array", F.array_remove(issues_array, None))

# Conversion en JSON pour MySQL
df = df.withColumn("quality_issues_json", F.to_json("quality_issues_array"))
```

**Exemple de valeur**:
```json
["SUGARS_OUT_OF_RANGE", "SALT_OUT_OF_RANGE"]
```

**Stockage**:
- Colonne: `quality_issues_json` (STRING/JSON)
- Tables: `products_silver.parquet`, `fact_nutrition_snapshot` (MySQL)

---

## 📊 Métriques et KPIs

### KPIs Générés Automatiquement

**Localisation**: `etl/gold_off.py` fonction `export_kpis()` lignes 499-548

#### KPI 1: Top 10 marques par ratio Nutri-Score A/B
**Fichier**: `data/gold/reports/kpi_top10_brands_ab_ratio.csv`  
**SQL**:
```sql
SELECT p.brand_name,
       AVG(CASE WHEN f.nutriscore_grade IN ('a','b') THEN 1 ELSE 0 END) AS ratio_ab,
       COUNT(*) AS n_products
FROM fact_nutrition_snapshot f
JOIN dim_product p ON p.product_sk = f.product_sk AND p.is_current = 1
GROUP BY p.brand_name
HAVING n_products >= 5
ORDER BY ratio_ab DESC, n_products DESC
LIMIT 10;
```

**Dimension**: Conformité (Nutri-Score)  
**Utilité**: Identifier les marques avec les meilleurs profils nutritionnels

#### KPI 2: Liste des anomalies nutritionnelles
**Fichier**: `data/gold/reports/kpi_anomalies_list.csv`  
**SQL**:
```sql
SELECT p.code, p.product_name, p.brand_name, 
       f.sugars_100g, f.salt_100g, f.quality_issues_json
FROM fact_nutrition_snapshot f
JOIN dim_product p ON p.product_sk = f.product_sk AND p.is_current = 1
WHERE (f.sugars_100g > 80 OR f.salt_100g > 25)
ORDER BY f.sugars_100g DESC, f.salt_100g DESC
LIMIT 200;
```

**Dimension**: Exactitude  
**Utilité**: Audit des valeurs hors bornes pour correction

#### KPI 3: Complétude par marque
**Fichier**: `data/gold/reports/kpi_completeness_by_brand.csv`  
**SQL**:
```sql
SELECT p.brand_name,
       AVG(f.completeness_score) AS avg_completeness,
       COUNT(*) AS n_products
FROM fact_nutrition_snapshot f
JOIN dim_product p ON p.product_sk = f.product_sk AND p.is_current = 1
GROUP BY p.brand_name
ORDER BY avg_completeness DESC
LIMIT 50;
```

**Dimension**: Complétude  
**Utilité**: Benchmarking qualité entre marques

#### KPI 4: Évolution hebdomadaire de complétude
**Fichier**: `data/gold/reports/kpi_weekly_completeness.csv`  
**SQL**:
```sql
SELECT t.year, t.iso_week,
       AVG(f.completeness_score) AS avg_completeness,
       COUNT(*) AS n_rows
FROM fact_nutrition_snapshot f
JOIN dim_time t ON t.time_sk = f.time_sk
GROUP BY t.year, t.iso_week
ORDER BY t.year, t.iso_week;
```

**Dimension**: Fraîcheur + Complétude  
**Utilité**: Tendances qualité dans le temps

---

## 🔍 Tests Automatisés

### Test 1: Taux de nullité raisonnables
**Fichier**: `tests/test_quality_rates.py`  
**Implémentation**:
```python
def test_quality_null_rates_are_reasonable():
    # Vérifie que les taux de nulls sont < 95%
    # - nutriscore_grade
    # - energy_kcal_100g
    # - brand_name (dans dim_product)
    
    assert 0 <= pct_ns <= 95
    assert 0 <= pct_energy <= 95
    assert 0 <= pct_brand <= 95
```

**Dimension**: Complétude  
**Seuil**: < 95% de valeurs nulles

### Test 2: Comptages Gold cohérents
**Fichier**: `tests/test_gold_mysql_counts.py`  
**Implémentation**: Vérifie que les tables Gold contiennent des données

### Test 3: Validation Silver Parquet
**Fichier**: `tests/test_silver_parquet.py`  
**Implémentation**: Vérifie structure et types Silver

---

## 📈 Résultats Réels (Dataset Actuel)

### Métriques sur 83,330 produits

| Métrique | Valeur | Commentaire |
|----------|--------|-------------|
| **Unicité** | 100% | Dédoublonnage effectif |
| **Complétude moyenne** | ~0.65 | 65% d'informations présentes |
| **Anomalies détectées** | 397 | 0.48% des produits |
| **Nutri-Score renseigné** | 32.6% | Source OpenFoodFacts incomplète |
| **Marque renseignée** | 61.5% | Produits génériques fréquents |
| **Catégorie renseignée** | 42.2% | Taxonomie à enrichir |

**Interprétation**:
- ✅ Excellente qualité des données nutritionnelles (>99% dans bornes)
- ⚠️ Complétude métadata à améliorer (marques, catégories)
- ⚠️ Nutri-Score à calculer automatiquement si manquant

---

## 🎯 Alignement avec le Cours TRDE703

### 6 Dimensions de Qualité (toutes couvertes)

| Dimension | Règles | Implémentation |
|-----------|--------|----------------|
| **1. Unicité** | U01 | Dédoublonnage par code + date |
| **2. Complétude** | C01 | Score 4 composantes |
| **3. Conformité** | CF01-CF03 | Normalisation, parsing |
| **4. Exactitude** | E01-E04 | Bornes nutritionnelles |
| **5. Cohérence** | CO01-CO02 | Harmonisation unités |
| **6. Fraîcheur** | F01 | Timestamps conservés |

### Principes Appliqués

✅ **Mesurabilité**: 
- Score de complétude quantifiable (0-1)
- Taux d'anomalies calculé
- KPIs exportés en CSV

✅ **Traçabilité**:
- Anomalies stockées en JSON
- Date de modification conservée
- SCD Type 2 dans Gold

✅ **Automatisation**:
- Règles dans code ETL (pas manuelles)
- KPIs générés à chaque run
- Tests pytest automatiques

✅ **Documentation**:
- Ce fichier (documentation technique)
- Commentaires dans le code
- Schéma SQL documenté

---

## 📚 Références

### Fichiers Source
- `etl/silver_off.py` - Couche Silver avec règles qualité (lignes 70-320)
- `etl/gold_off.py` - Génération KPIs (lignes 499-548)
- `sql/01_ddl_off_dm.sql` - Schéma Gold avec quality_issues_json
- `sql/03_queries_kpi.sql` - Requêtes analytiques qualité
- `tests/test_quality_rates.py` - Tests automatisés

### Standards
- OpenFoodFacts API: https://world.openfoodfacts.org/data
- Nutri-Score: https://www.santepubliquefrance.fr/
- Taxonomies: https://static.openfoodfacts.org/data/taxonomies/

---

**Version**: 1.0  
**Dernière mise à jour**: 19 janvier 2026  
**Auteur**: OBIANG ABAGHA Presley  
**Cours**: TRDE703 - Atelier Intégration de Données

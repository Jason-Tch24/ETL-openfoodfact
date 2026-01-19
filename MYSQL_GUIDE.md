# 🗄️ Guide MySQL - Base de données OpenFoodFacts

## ✅ État : BASE DE DONNÉES CRÉÉE ET OPÉRATIONNELLE

### 📊 Résumé
- **5 tables** créées avec succès
- **11 index** pour optimiser les requêtes
- **5 clés étrangères** pour garantir l'intégrité
- **Architecture en étoile** (Star Schema)
- Prête à recevoir les données du pipeline ETL

---

## 🔌 Informations de Connexion

```
Host:     127.0.0.1
Port:     3307
Database: off_dm
User:     off_user
Password: off_pass
```

---

## 🛠️ Commandes Utiles

### Vérifier l'état de la base de données
```bash
conda run -p ./.conda_env python check_database.py
```

### Se connecter à MySQL (CLI)
```bash
docker exec -it trde703_mysql mysql -u off_user -poff_pass off_dm
```

### Voir toutes les tables
```bash
docker exec trde703_mysql mysql -uoff_user -poff_pass off_dm -e "SHOW TABLES;"
```

### Compter les enregistrements par table
```bash
docker exec trde703_mysql mysql -uoff_user -poff_pass off_dm -e "
SELECT 
  (SELECT COUNT(*) FROM dim_time) as dim_time,
  (SELECT COUNT(*) FROM dim_brand) as dim_brand,
  (SELECT COUNT(*) FROM dim_category) as dim_category,
  (SELECT COUNT(*) FROM dim_product) as dim_product,
  (SELECT COUNT(*) FROM fact_nutrition_snapshot) as fact_nutrition;
"
```

### Voir la structure d'une table
```bash
docker exec trde703_mysql mysql -uoff_user -poff_pass off_dm -e "DESCRIBE fact_nutrition_snapshot;"
```

### Voir les index
```bash
docker exec trde703_mysql mysql -uoff_user -poff_pass off_dm -e "
SHOW INDEX FROM fact_nutrition_snapshot;
"
```

### Sauvegarder la base de données
```bash
docker exec trde703_mysql mysqldump -uoff_user -poff_pass off_dm > backup_off_dm_$(date +%Y%m%d).sql
```

### Restaurer une sauvegarde
```bash
docker exec -i trde703_mysql mysql -uoff_user -poff_pass off_dm < backup_off_dm_YYYYMMDD.sql
```

---

## 📋 Structure des Tables

### 1. **dim_time** (Dimension Temporelle)
- `time_sk` → Clé primaire
- `date`, `year`, `month`, `week`

### 2. **dim_brand** (Dimension Marques)
- `brand_sk` → Clé primaire
- `brand_name` → Nom unique de la marque

### 3. **dim_category** (Dimension Catégories)
- `category_sk` → Clé primaire
- `category_name` → Nom unique
- `parent_category_sk` → Hiérarchie
- `level` → Niveau dans la hiérarchie

### 4. **dim_product** (Dimension Produits)
- `product_sk` → Clé primaire
- `code` → Code-barres
- `product_name` → Nom du produit
- `brand_sk` → FK vers dim_brand
- `primary_category_sk` → FK vers dim_category
- `effective_from`, `effective_to` → Historisation (SCD Type 2)
- `is_current` → Indicateur version actuelle

### 5. **fact_nutrition_snapshot** (Table de Faits)
- `fact_id` → Clé primaire
- `product_sk` → FK vers dim_product
- `time_sk` → FK vers dim_time
- Nutriments : `energy_kcal_100g`, `fat_100g`, `proteins_100g`, etc.
- `nutriscore_grade` → Score nutritionnel
- `nova_group` → Niveau de transformation
- `completeness_score` → Complétude des données
- `quality_issues_json` → Problèmes de qualité (JSON)

---

## 🔍 Requêtes Exemples

### Compter les produits par Nutri-Score
```sql
SELECT 
  nutriscore_grade,
  COUNT(*) as count
FROM fact_nutrition_snapshot
WHERE nutriscore_grade IS NOT NULL
GROUP BY nutriscore_grade
ORDER BY nutriscore_grade;
```

### Top 10 marques par nombre de produits
```sql
SELECT 
  b.brand_name,
  COUNT(DISTINCT p.product_sk) as product_count
FROM dim_product p
JOIN dim_brand b ON p.brand_sk = b.brand_sk
WHERE p.is_current = 1
GROUP BY b.brand_name
ORDER BY product_count DESC
LIMIT 10;
```

### Moyenne nutritionnelle par catégorie
```sql
SELECT 
  c.category_name,
  AVG(f.energy_kcal_100g) as avg_kcal,
  AVG(f.proteins_100g) as avg_proteins,
  AVG(f.sugars_100g) as avg_sugars,
  COUNT(*) as product_count
FROM fact_nutrition_snapshot f
JOIN dim_product p ON f.product_sk = p.product_sk
JOIN dim_category c ON p.primary_category_sk = c.category_sk
WHERE f.energy_kcal_100g IS NOT NULL
GROUP BY c.category_name
ORDER BY product_count DESC
LIMIT 20;
```

---

## 🚀 Pipeline ETL

### Charger les données dans MySQL
```bash
# Exécuter tout le pipeline (téléchargement + transformation + chargement)
./run.sh all
```

### Ou étape par étape
```bash
# 1. Bronze (lecture des données brutes)
conda run -p ./.conda_env python etl/bronze_off.py

# 2. Silver (nettoyage et transformation)
conda run -p ./.conda_env python etl/silver_off.py

# 3. Gold (chargement dans MySQL)
conda run -p ./.conda_env python etl/gold_off.py
```

---

## 🧪 Tests

### Tester les données chargées
```bash
conda run -p ./.conda_env pytest tests/test_gold_mysql_counts.py -v
```

---

## 📊 Requêtes Analytiques Avancées

Le fichier `sql/03_queries_kpi.sql` contient des requêtes pour :
- Distribution des Nutri-Scores
- Analyse nutritionnelle par catégorie
- Taux de complétude des données
- Détection d'anomalies
- KPIs de qualité

Pour exécuter ces requêtes :
```bash
docker exec -i trde703_mysql mysql -uoff_user -poff_pass off_dm < sql/03_queries_kpi.sql
```

---

## 🔒 Sécurité

**Important** : Dans un environnement de production :
- Changez le mot de passe par défaut
- Limitez les accès réseau
- Activez SSL/TLS
- Configurez des backups automatiques

---

## 📚 Documentation

- **DATABASE_READY.txt** → Rapport détaillé de la structure
- **sql/01_ddl_off_dm.sql** → Script de création du schéma
- **sql/02_dml_upsert_gold.sql** → Procédures d'insertion
- **sql/03_queries_kpi.sql** → Requêtes analytiques

---

## ✅ Checklist de Validation

- [x] Base de données `off_dm` créée
- [x] 5 tables créées avec succès
- [x] Clés primaires configurées
- [x] Clés étrangères fonctionnelles
- [x] Index optimisés créés
- [x] Tests d'insertion/lecture réussis
- [x] Connexion Python fonctionnelle
- [x] Prêt pour PySpark
- [ ] Données chargées (après exécution du pipeline)

---

## 🎯 Prochaine Étape

**Charger les données dans la base :**
```bash
./run.sh all
```

Cela va télécharger, transformer et charger automatiquement les données OpenFoodFacts dans MySQL !

---

## 🔒 Note Importante

**Aucun code SQL n'a été modifié**. Le script original `sql/01_ddl_off_dm.sql` a été exécuté tel quel.

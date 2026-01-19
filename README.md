# 🚀 Guide d'Installation et d'Utilisation - ETL OpenFoodFacts

## 📋 Prérequis

Le projet nécessite les composants suivants (tous déjà installés sur votre machine) :
- ✅ **Docker Desktop** - Pour la base de données MySQL
- ✅ **Java 17** - Pour Apache Spark
- ✅ **Python 3.11** - Via l'environnement conda créé
- ✅ **Conda** - Pour la gestion de l'environnement Python

## 🎯 Installation Automatique

Toutes les dépendances ont été installées automatiquement :

### ✅ Ce qui a été fait :

1. **Docker MySQL** 
   - Conteneur MySQL configuré et démarré
   - Port: 3307
   - Base de données: `off_dm`
   - Utilisateur: `off_user` / `off_pass`

2. **Environnement Python**
   - Environnement conda créé avec Python 3.11 (`.conda_env/`)
   - Packages installés :
     - `pyspark==3.5.0`
     - `mysql-connector-python==8.2.0`
     - `requests==2.31.0`
     - `PyYAML==6.0.1`
     - `pytest==7.4.3`
     - `python-dotenv==1.0.0`

3. **Configuration Java**
   - Java 17 configuré pour la compatibilité avec PySpark

4. **Fichiers de configuration**
   - `conf/app.env` - Variables d'environnement
   - `conf/config.yml` - Configuration du projet
   - `requirements.txt` - Liste des dépendances Python
   - `run.sh` - Script de démarrage du projet

## 🚀 Utilisation Rapide

### Option 1 : Exécuter tout le pipeline ETL automatiquement

```bash
./run.sh all
```

Cette commande va :
1. Télécharger les données OpenFoodFacts (si nécessaire)
2. Créer un échantillon de données
3. Le décompresser
4. Traiter la couche Bronze (lecture des données brutes)
5. Traiter la couche Silver (nettoyage et transformation)
6. Traiter la couche Gold (chargement dans MySQL)

### Option 2 : Exécuter étape par étape

1. **Démarrer le script de configuration**
   ```bash
   ./run.sh
   ```
   Cela affichera le menu avec toutes les commandes disponibles.

2. **Télécharger les données OpenFoodFacts**
   ```bash
   conda run -p ./.conda_env python etl/download_off_seed.py
   ```

3. **Créer l'échantillon**
   ```bash
   conda run -p ./.conda_env python etl/creer_echantillon_off.py
   ```

4. **Décompresser l'échantillon**
   ```bash
   conda run -p ./.conda_env python etl/decompresser_echantillon_off.py
   ```

5. **Traiter la couche Bronze**
   ```bash
   conda run -p ./.conda_env python etl/bronze_off.py
   ```

6. **Traiter la couche Silver**
   ```bash
   conda run -p ./.conda_env python etl/silver_off.py
   ```

7. **Traiter la couche Gold**
   ```bash
   conda run -p ./.conda_env python etl/gold_off.py
   ```

### Option 3 : Lancer les tests

```bash
conda run -p ./.conda_env pytest tests/
```

## 🐳 Gestion de Docker

### Vérifier l'état de MySQL
```bash
docker ps | grep mysql
```

### Arrêter MySQL
```bash
docker compose down
```

### Démarrer MySQL
```bash
docker compose up -d
```

### Se connecter à MySQL
```bash
docker exec -it trde703_mysql mysql -u off_user -poff_pass off_dm
```

## 📊 Structure des Données

Le projet utilise une architecture en couches (Medallion Architecture) :

```
data/
├── raw/              # Données brutes téléchargées
│   └── openfoodfacts_seed.jsonl.gz
├── bronze/           # Données brutes au format Parquet
│   └── products_bronze.parquet/
├── silver/           # Données nettoyées et transformées
│   └── products_silver.parquet/
└── gold/             # Données finales dans MySQL
    └── reports/      # Rapports générés
```

## 🛠️ Configuration de l'Environnement

Pour toute nouvelle session terminal, utilisez :

```bash
# Configurer Java 17
export JAVA_HOME="/Users/carnegie/Library/Java/JavaVirtualMachines/ms-17.0.16/Contents/Home"

# Ou sourcez le script
source setup_env.sh
```

## 📝 Fichiers SQL

Les requêtes SQL sont disponibles dans le dossier `sql/` :
- `01_ddl_off_dm.sql` - Création du schéma de données
- `02_dml_upsert_gold.sql` - Insertion/mise à jour des données
- `03_queries_kpi.sql` - Requêtes analytiques et KPIs

## 🧪 Tests

Trois types de tests sont disponibles :
- `test_silver_parquet.py` - Validation des données Silver
- `test_gold_mysql_counts.py` - Vérification des comptages MySQL
- `test_quality_rates.py` - Vérification des taux de qualité

## 🔧 Dépannage

### Problème : Docker n'est pas démarré
```bash
open -a Docker
sleep 30
docker compose up -d
```

### Problème : PySpark ne fonctionne pas
Vérifiez que Java 17 est utilisé :
```bash
export JAVA_HOME="/Users/carnegie/Library/Java/JavaVirtualMachines/ms-17.0.16/Contents/Home"
java -version
```

### Problème : Import error avec Python
Utilisez toujours `conda run -p ./.conda_env python` au lieu de `python` directement.

## 📚 Documentation du Projet

Consultez `docs/README.md` pour plus d'informations sur :
- Les objectifs du projet
- L'architecture du datamart
- Les transformations ETL appliquées

## 🎓 Auteur

Projet réalisé par OBIANG ABAGHA Presley, étudiant M1
TRDE703 - Atelier Intégration des Données

## 🚦 Statut

✅ **Projet prêt à l'emploi** - Toutes les dépendances sont installées et configurées.

Pour commencer immédiatement, exécutez :
```bash
./run.sh all
```

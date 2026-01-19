# 🚀 Démarrage Rapide - ETL OpenFoodFacts

## ✅ Installation Terminée !

Tout est prêt. Voici comment utiliser le projet :

## 🎯 Lancer le pipeline complet (recommandé)

```bash
cd /Users/carnegie/Documents/ETL-openfoodfact/ETL-openfoodfact
./run.sh all
```

## 📋 Ou voir le menu des commandes

```bash
./run.sh
```

## 📚 Documentation Complète

- **README.md** - Guide détaillé d'utilisation
- **INSTALLATION_SUCCESS.txt** - Récapitulatif de l'installation
- **docs/README.md** - Documentation du projet original

## 🔑 Informations Importantes

### MySQL (Docker)
- **Host**: 127.0.0.1
- **Port**: 3307
- **Database**: off_dm
- **User**: off_user
- **Password**: off_pass

### Commandes Docker
```bash
# Vérifier MySQL
/usr/local/bin/docker ps | grep mysql

# Arrêter MySQL
/usr/local/bin/docker compose down

# Démarrer MySQL
/usr/local/bin/docker compose up -d
```

### Python
Toujours utiliser l'environnement conda :
```bash
conda run -p ./.conda_env python <script.py>
```

## 📁 Structure du Projet

```
etl/                    # Scripts ETL
├── download_off_seed.py    # Téléchargement
├── creer_echantillon_off.py    # Échantillonnage
├── decompresser_echantillon_off.py    # Décompression
├── bronze_off.py       # Couche Bronze
├── silver_off.py       # Couche Silver
└── gold_off.py         # Couche Gold → MySQL

data/
├── raw/                # Données brutes
├── bronze/             # Parquet brut
├── silver/             # Parquet nettoyé
└── gold/               # Données finales + rapports

tests/                  # Tests unitaires
sql/                    # Schémas et requêtes SQL
conf/                   # Configuration
```

## ⚠️ Note Importante

**Aucun code Python n'a été modifié** - Tous les fichiers ETL sont intacts.

Seuls des fichiers de configuration et d'aide ont été ajoutés :
- requirements.txt
- conf/app.env
- run.sh
- README.md
- setup_env.sh
- .gitignore
- INSTALLATION_SUCCESS.txt
- QUICKSTART.md (ce fichier)

**Le projet fonctionne exactement comme prévu par l'auteur original ! 🔒**

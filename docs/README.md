# Projet TRDE703 - Atelier Intégration des Données

## Objectif

Construire un datamart "OpenFoodFacts Nutrition & Qualité" à partir des données OpenFoodFacts.
- Source : exports JSON/CSV OpenFoodFacts
- ETL : Apache Spark (PySpark)
- Cible : MySQL (datamart en étoile)

## Étapes principales

1. Collecte des données OpenFoodFacts (fichiers JSON/CSV).
2. Nettoyage et préparation avec Apache Spark (zone Bronze/Silver).
3. Modélisation en étoile (dimensions + table de faits).
4. Chargement vers MySQL via JDBC (zone Gold).
5. Requêtes SQL analytiques (Nutri-Score, nutriments, complétude, anomalies...).

## Auteur

Projet réalisé par OBIANG ABAGHA Presley, étudiant M1
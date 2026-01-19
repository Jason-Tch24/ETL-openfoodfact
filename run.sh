#!/bin/bash

# Script de démarrage du projet ETL-openfoodfact
# Ce script configure l'environnement et lance les commandes nécessaires

set -e

# Couleurs pour les messages
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}╔════════════════════════════════════════════════════════╗${NC}"
echo -e "${BLUE}║  ETL OpenFoodFacts - Script de démarrage              ║${NC}"
echo -e "${BLUE}╚════════════════════════════════════════════════════════╝${NC}"
echo ""

# Configuration de Java 17
export JAVA_HOME="/Users/carnegie/Library/Java/JavaVirtualMachines/ms-17.0.16/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"

# Configuration du chemin conda
CONDA_ENV_PATH="./.conda_env"
export PYSPARK_PYTHON="$PWD/$CONDA_ENV_PATH/bin/python"
export PYSPARK_DRIVER_PYTHON="$PWD/$CONDA_ENV_PATH/bin/python"

echo -e "${GREEN}✅ Environnement configuré :${NC}"
echo -e "   ${BLUE}→${NC} JAVA_HOME: $JAVA_HOME"
echo -e "   ${BLUE}→${NC} Python: $PYSPARK_PYTHON"
echo -e "   ${BLUE}→${NC} Java: $(java -version 2>&1 | head -1)"
echo ""

# Vérifier que Docker est démarré
echo -e "${YELLOW}🔍 Vérification de Docker...${NC}"
if ! /usr/local/bin/docker ps &> /dev/null; then
    echo -e "${RED}❌ Docker n'est pas démarré !${NC}"
    echo -e "${YELLOW}   Démarrage de Docker Desktop...${NC}"
    open -a Docker
    echo -e "${YELLOW}   Attente du démarrage de Docker (30s)...${NC}"
    sleep 30
fi

# Vérifier que le conteneur MySQL est démarré
echo -e "${YELLOW}🔍 Vérification du conteneur MySQL...${NC}"
if ! /usr/local/bin/docker ps | grep -q "trde703_mysql"; then
    echo -e "${YELLOW}   Démarrage du conteneur MySQL...${NC}"
    /usr/local/bin/docker compose up -d
    echo -e "${YELLOW}   Attente de l'initialisation de MySQL (15s)...${NC}"
    sleep 15
fi

echo -e "${GREEN}✅ MySQL est opérationnel${NC}"
echo ""

# Afficher le menu
echo -e "${BLUE}════════════════════════════════════════════════════════${NC}"
echo -e "${BLUE}Commandes disponibles :${NC}"
echo -e "${BLUE}════════════════════════════════════════════════════════${NC}"
echo ""
echo -e "${GREEN}1. Télécharger les données OpenFoodFacts${NC}"
echo -e "   ${YELLOW}→${NC} conda run -p $CONDA_ENV_PATH python etl/download_off_seed.py"
echo ""
echo -e "${GREEN}2. Créer l'échantillon de données${NC}"
echo -e "   ${YELLOW}→${NC} conda run -p $CONDA_ENV_PATH python etl/creer_echantillon_off.py"
echo ""
echo -e "${GREEN}3. Décompresser l'échantillon${NC}"
echo -e "   ${YELLOW}→${NC} conda run -p $CONDA_ENV_PATH python etl/decompresser_echantillon_off.py"
echo ""
echo -e "${GREEN}4. Traiter la couche Bronze${NC}"
echo -e "   ${YELLOW}→${NC} conda run -p $CONDA_ENV_PATH python etl/bronze_off.py"
echo ""
echo -e "${GREEN}5. Traiter la couche Silver${NC}"
echo -e "   ${YELLOW}→${NC} conda run -p $CONDA_ENV_PATH python etl/silver_off.py"
echo ""
echo -e "${GREEN}6. Traiter la couche Gold (charger dans MySQL)${NC}"
echo -e "   ${YELLOW}→${NC} conda run -p $CONDA_ENV_PATH python etl/gold_off.py"
echo ""
echo -e "${GREEN}7. Lancer tous les tests${NC}"
echo -e "   ${YELLOW}→${NC} conda run -p $CONDA_ENV_PATH pytest tests/"
echo ""
echo -e "${GREEN}8. Arrêter MySQL${NC}"
echo -e "   ${YELLOW}→${NC} /usr/local/bin/docker compose down"
echo ""
echo -e "${BLUE}════════════════════════════════════════════════════════${NC}"
echo ""

# Si un argument est fourni, exécuter la commande correspondante
if [ "$1" == "all" ]; then
    echo -e "${BLUE}🚀 Exécution de tout le pipeline ETL...${NC}"
    echo ""
    
    if [ ! -f "data/raw/openfoodfacts_seed.jsonl.gz" ]; then
        echo -e "${YELLOW}📥 Téléchargement des données...${NC}"
        conda run -p $CONDA_ENV_PATH python etl/download_off_seed.py
    fi
    
    if [ ! -f "data/raw/openfoodfacts_seed_sample_hash.jsonl.gz" ]; then
        echo -e "${YELLOW}🔨 Création de l'échantillon...${NC}"
        conda run -p $CONDA_ENV_PATH python etl/creer_echantillon_off.py
    fi
    
    if [ ! -f "data/raw/openfoodfacts_seed_sample_hash.jsonl" ]; then
        echo -e "${YELLOW}📦 Décompression...${NC}"
        conda run -p $CONDA_ENV_PATH python etl/decompresser_echantillon_off.py
    fi
    
    echo -e "${YELLOW}🥉 Traitement Bronze...${NC}"
    conda run -p $CONDA_ENV_PATH python etl/bronze_off.py
    
    echo -e "${YELLOW}🥈 Traitement Silver...${NC}"
    conda run -p $CONDA_ENV_PATH python etl/silver_off.py
    
    echo -e "${YELLOW}🥇 Traitement Gold...${NC}"
    conda run -p $CONDA_ENV_PATH python etl/gold_off.py
    
    echo ""
    echo -e "${GREEN}✅ Pipeline ETL terminé avec succès !${NC}"
fi

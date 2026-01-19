"""
Script d'initialisation de Great Expectations pour le projet OpenFoodFacts ETL.

Ce script crée la structure Great Expectations et configure les suites d'expectations
pour les couches Bronze, Silver et Gold.
"""

import os
import sys
from pathlib import Path

# Ajouter le chemin du projet au PYTHONPATH
BASE_DIR = Path(__file__).parent.parent
sys.path.insert(0, str(BASE_DIR))

import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest
from great_expectations.data_context import BaseDataContext
from great_expectations.data_context.types.base import (
    DataContextConfig,
    FilesystemStoreBackendDefaults,
)

print("=== Initialisation de Great Expectations ===\n")

# Chemins
GX_DIR = BASE_DIR / "great_expectations"
DATA_DIR = BASE_DIR / "data"

# Créer le répertoire great_expectations s'il n'existe pas
GX_DIR.mkdir(exist_ok=True)

print(f"Répertoire GX : {GX_DIR}")
print(f"Répertoire Data : {DATA_DIR}\n")

# Configuration du Data Context
print(">>> Configuration du Data Context...")

context_config = DataContextConfig(
    config_version=3,
    plugins_directory=None,
    config_variables_file_path=None,
    datasources={
        "spark_datasource": {
            "class_name": "Datasource",
            "execution_engine": {
                "class_name": "SparkDFExecutionEngine",
                "spark_config": {
                    "spark.app.name": "OpenFoodFacts_GX",
                    "spark.master": "local[*]",
                },
            },
            "data_connectors": {
                "default_runtime_data_connector": {
                    "class_name": "RuntimeDataConnector",
                    "batch_identifiers": ["batch_id"],
                }
            },
        }
    },
    stores={
        "expectations_store": {
            "class_name": "ExpectationsStore",
            "store_backend": {
                "class_name": "TupleFilesystemStoreBackend",
                "base_directory": str(GX_DIR / "expectations"),
            },
        },
        "validations_store": {
            "class_name": "ValidationsStore",
            "store_backend": {
                "class_name": "TupleFilesystemStoreBackend",
                "base_directory": str(GX_DIR / "uncommitted" / "validations"),
            },
        },
        "evaluation_parameter_store": {
            "class_name": "EvaluationParameterStore",
        },
        "checkpoint_store": {
            "class_name": "CheckpointStore",
            "store_backend": {
                "class_name": "TupleFilesystemStoreBackend",
                "base_directory": str(GX_DIR / "checkpoints"),
            },
        },
    },
    expectations_store_name="expectations_store",
    validations_store_name="validations_store",
    evaluation_parameter_store_name="evaluation_parameter_store",
    checkpoint_store_name="checkpoint_store",
    data_docs_sites={
        "local_site": {
            "class_name": "SiteBuilder",
            "show_how_to_buttons": True,
            "store_backend": {
                "class_name": "TupleFilesystemStoreBackend",
                "base_directory": str(GX_DIR / "uncommitted" / "data_docs" / "local_site"),
            },
            "site_index_builder": {
                "class_name": "DefaultSiteIndexBuilder",
            },
        }
    },
    anonymous_usage_statistics={
        "enabled": False,
        "data_context_id": "openff-etl-project",
    },
)

# Créer les répertoires nécessaires
print(">>> Création de la structure de répertoires...")
(GX_DIR / "expectations").mkdir(parents=True, exist_ok=True)
(GX_DIR / "checkpoints").mkdir(parents=True, exist_ok=True)
(GX_DIR / "uncommitted" / "validations").mkdir(parents=True, exist_ok=True)
(GX_DIR / "uncommitted" / "data_docs" / "local_site").mkdir(parents=True, exist_ok=True)
(GX_DIR / "plugins").mkdir(parents=True, exist_ok=True)

# Sauvegarder la configuration
config_file = GX_DIR / "great_expectations.yml"
print(f">>> Sauvegarde de la configuration dans {config_file}")

import yaml

with open(config_file, "w") as f:
    yaml.dump(context_config.to_json_dict(), f, default_flow_style=False)

print("\n✅ Great Expectations initialisé avec succès !")
print(f"\nStructure créée dans : {GX_DIR}")
print("""
Prochaines étapes :
1. Créer les suites d'expectations (Bronze, Silver, Gold)
2. Intégrer les validations dans le pipeline ETL
3. Générer les rapports Data Docs
""")

# Créer un fichier .gitignore pour le répertoire uncommitted
gitignore_file = GX_DIR / "uncommitted" / ".gitignore"
with open(gitignore_file, "w") as f:
    f.write("*\n!.gitignore\n")

print(f"\n✅ Fichier .gitignore créé dans uncommitted/")
print("\n=== Initialisation terminée ===")

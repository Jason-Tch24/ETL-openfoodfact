"""
Example: Basic ETL Pipeline Usage
This example demonstrates how to use the ETL pipeline to extract,
transform, and load OpenFoodFacts data.
"""

import sys
import os

# Add project root to path
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, project_root)

from src.utils.logger import setup_logging  # noqa: E402
from src.etl.extract.openfoodfacts_extractor import OpenFoodFactsExtractor  # noqa: E402
from src.etl.transform.openfoodfacts_transformer import OpenFoodFactsTransformer  # noqa: E402
from src.etl.load.csv_loader import CSVLoader  # noqa: E402
from src.etl.pipeline import ETLPipeline  # noqa: E402


def main():
    """Run a simple ETL pipeline example"""

    # Setup logging
    setup_logging(log_level="INFO")

    # Configure extractor - fetch 2 pages of 10 products each
    extractor = OpenFoodFactsExtractor({
        "page_size": 10,
        "max_pages": 2
    })

    # Configure transformer - keep only complete records
    transformer = OpenFoodFactsTransformer({
        "remove_incomplete": True,
        "required_fields": [
            "code",
            "product_name",
            "brands",
            "categories"
        ]
    })

    # Configure loader - save to CSV
    loader = CSVLoader({
        "output_path": "data/processed/example_products.csv"
    })

    # Create and run pipeline
    pipeline = ETLPipeline(extractor, transformer, loader)

    # Run with optional search query
    success = pipeline.run(search_query="chocolate")

    if success:
        print("\n✓ Pipeline completed successfully!")
        print("Check data/processed/example_products.csv for results")
    else:
        print("\n✗ Pipeline failed. Check logs for details.")

    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())

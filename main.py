"""
Main Entry Point
Example usage of the ETL pipeline for OpenFoodFacts
"""

import sys
import os

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

from src.utils.logger import setup_logging  # noqa: E402
from src.utils.config import ConfigManager  # noqa: E402
from src.etl.extract.openfoodfacts_extractor import OpenFoodFactsExtractor  # noqa: E402
from src.etl.transform.openfoodfacts_transformer import OpenFoodFactsTransformer  # noqa: E402
from src.etl.load.csv_loader import CSVLoader  # noqa: E402
from src.etl.pipeline import ETLPipeline  # noqa: E402


def main():
    """
    Main function to run the ETL pipeline.
    """
    # Setup logging
    setup_logging(log_level="INFO")

    # Load configuration
    config_file = "config/config.yaml"
    if os.path.exists(config_file):
        config = ConfigManager(config_file)
    else:
        config = ConfigManager()

    # Initialize ETL components
    extractor_config = {
        "page_size": config.get("extractor.page_size", 20),
        "max_pages": config.get("extractor.max_pages", 1)
    }
    extractor = OpenFoodFactsExtractor(extractor_config)

    transformer_config = {
        "remove_incomplete": config.get("transformer.remove_incomplete", True)
    }
    transformer = OpenFoodFactsTransformer(transformer_config)

    loader_config = {
        "output_path": config.get("loader.output_path", "data/processed/products.csv")
    }
    loader = CSVLoader(loader_config)

    # Create and run pipeline
    pipeline = ETLPipeline(
        extractor=extractor,
        transformer=transformer,
        loader=loader
    )

    # Run the pipeline
    search_query = config.get("search_query", None)
    success = pipeline.run(search_query=search_query)

    # Exit with appropriate code
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()

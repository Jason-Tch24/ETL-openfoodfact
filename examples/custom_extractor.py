"""
Example: Custom Extractor
This example shows how to create a custom extractor for a different data source.
"""

import sys
import os

# Add project root to path
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, project_root)

from typing import Any, List, Dict  # noqa: E402
from src.etl.extract.base_extractor import BaseExtractor  # noqa: E402


class CustomJSONExtractor(BaseExtractor):
    """
    Example custom extractor that reads from a JSON file.
    """

    def __init__(self, config: Dict[str, Any] = None):
        super().__init__(config)
        self.file_path = self.config.get("file_path", "data/raw/input.json")

    def extract(self) -> List[Dict[str, Any]]:
        """
        Extract data from a JSON file.

        Returns:
            List of dictionaries from the JSON file
        """
        import json

        self.logger.info(f"Reading data from {self.file_path}")

        try:
            with open(self.file_path, 'r') as f:
                data = json.load(f)

            self.logger.info(f"Successfully loaded {len(data)} records")
            return data

        except FileNotFoundError:
            self.logger.error(f"File not found: {self.file_path}")
            return []
        except json.JSONDecodeError as e:
            self.logger.error(f"Invalid JSON format: {str(e)}")
            return []

    def validate_config(self) -> bool:
        """Validate the configuration"""
        if not self.file_path:
            self.logger.error("file_path must be specified")
            return False
        return True


# Example usage
if __name__ == "__main__":
    from src.utils.logger import setup_logging

    setup_logging()

    # Create sample data file
    import json
    sample_data = [
        {"id": 1, "name": "Product A", "price": 10.99},
        {"id": 2, "name": "Product B", "price": 20.50},
        {"id": 3, "name": "Product C", "price": 15.75}
    ]

    os.makedirs("data/raw", exist_ok=True)
    with open("data/raw/sample.json", 'w') as f:
        json.dump(sample_data, f, indent=2)

    # Use the custom extractor
    extractor = CustomJSONExtractor({"file_path": "data/raw/sample.json"})
    data = extractor.extract()

    print(f"\nExtracted {len(data)} records:")
    for record in data:
        print(f"  - {record}")

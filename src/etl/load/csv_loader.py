"""
CSV File Loader
Loads data to CSV files
"""

from typing import Any, Dict, Optional
import pandas as pd
import os
from .base_loader import BaseLoader


class CSVLoader(BaseLoader):
    """
    Loader for CSV files.
    Saves data to CSV format.
    """

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the CSV loader.

        Args:
            config: Configuration dictionary containing:
                - output_path: Path to save the CSV file
                - index: Whether to include index in CSV
                - encoding: File encoding (default: utf-8)
        """
        super().__init__(config)
        self.output_path = self.config.get("output_path", "data/processed/output.csv")
        self.index = self.config.get("index", False)
        self.encoding = self.config.get("encoding", "utf-8")

    def load(self, data: pd.DataFrame) -> bool:
        """
        Load data to a CSV file.

        Args:
            data: DataFrame to save

        Returns:
            True if successful, False otherwise
        """
        try:
            self.logger.info(f"Loading {len(data)} records to {self.output_path}")

            # Create directory if it doesn't exist
            os.makedirs(os.path.dirname(self.output_path), exist_ok=True)

            # Save to CSV
            data.to_csv(
                self.output_path,
                index=self.index,
                encoding=self.encoding
            )

            self.logger.info(f"Successfully saved data to {self.output_path}")
            return True

        except Exception as e:
            self.logger.error(f"Error loading data to CSV: {str(e)}")
            return False

    def validate_config(self) -> bool:
        """
        Validate the loader configuration.

        Returns:
            True if valid, False otherwise
        """
        if not self.output_path:
            self.logger.error("output_path must be specified")
            return False

        return True

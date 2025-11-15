"""
OpenFoodFacts Data Transformer
Cleans and transforms OpenFoodFacts product data
"""

from typing import Any, Dict, List, Optional
import pandas as pd
from .base_transformer import BaseTransformer


class OpenFoodFactsTransformer(BaseTransformer):
    """
    Transformer for OpenFoodFacts product data.
    Handles data cleaning, normalization, and enrichment.
    """

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the OpenFoodFacts transformer.

        Args:
            config: Configuration dictionary containing:
                - required_fields: List of required fields to keep
                - remove_incomplete: Whether to remove incomplete records
        """
        super().__init__(config)
        self.required_fields = self.config.get("required_fields", [
            "code", "product_name", "brands", "categories",
            "nutriscore_grade", "ingredients_text"
        ])
        self.remove_incomplete = self.config.get("remove_incomplete", True)

    def transform(self, data: List[Dict[str, Any]]) -> pd.DataFrame:
        """
        Transform OpenFoodFacts product data.

        Args:
            data: List of product dictionaries

        Returns:
            Transformed pandas DataFrame
        """
        self.logger.info(f"Starting transformation of {len(data)} products")

        # Convert to DataFrame
        df = pd.DataFrame(data)

        if df.empty:
            self.logger.warning("Empty dataset received")
            return df

        # Select required fields (if they exist)
        available_fields = [f for f in self.required_fields if f in df.columns]
        df = df[available_fields]

        # Clean data
        df = self._clean_data(df)

        # Remove incomplete records if configured
        if self.remove_incomplete:
            initial_count = len(df)
            df = df.dropna(subset=["code", "product_name"])
            removed_count = initial_count - len(df)
            self.logger.info(f"Removed {removed_count} incomplete records")

        self.logger.info(f"Transformation complete: {len(df)} products remaining")
        return df

    def _clean_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Clean the DataFrame.

        Args:
            df: Input DataFrame

        Returns:
            Cleaned DataFrame
        """
        # Make a copy to avoid SettingWithCopyWarning
        df = df.copy()

        # Remove duplicates based on product code
        if "code" in df.columns:
            initial_count = len(df)
            df = df.drop_duplicates(subset=["code"], keep="first")
            removed_count = initial_count - len(df)
            if removed_count > 0:
                self.logger.info(f"Removed {removed_count} duplicate products")

        # Strip whitespace from string columns
        for col in df.select_dtypes(include=["object"]).columns:
            df[col] = df[col].str.strip() if hasattr(df[col], "str") else df[col]

        # Convert empty strings to None
        df = df.replace("", None)

        return df

    def validate_config(self) -> bool:
        """
        Validate the transformer configuration.

        Returns:
            True if valid, False otherwise
        """
        if not isinstance(self.required_fields, list):
            self.logger.error("required_fields must be a list")
            return False

        return True

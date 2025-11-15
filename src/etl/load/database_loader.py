"""
Database Loader
Loads data to a database using SQLAlchemy
"""

from typing import Any, Dict, Optional
import pandas as pd
from sqlalchemy import create_engine
from .base_loader import BaseLoader


class DatabaseLoader(BaseLoader):
    """
    Loader for databases.
    Saves data to a database using SQLAlchemy.
    """

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the database loader.

        Args:
            config: Configuration dictionary containing:
                - connection_string: Database connection string
                - table_name: Name of the table to load data into
                - if_exists: How to behave if table exists (fail, replace, append)
        """
        super().__init__(config)
        self.connection_string = self.config.get("connection_string")
        self.table_name = self.config.get("table_name", "products")
        self.if_exists = self.config.get("if_exists", "replace")

    def load(self, data: pd.DataFrame) -> bool:
        """
        Load data to a database.

        Args:
            data: DataFrame to save

        Returns:
            True if successful, False otherwise
        """
        if not self.connection_string:
            self.logger.error("No connection string provided")
            return False

        try:
            self.logger.info(f"Loading {len(data)} records to table {self.table_name}")

            # Create database engine
            engine = create_engine(self.connection_string)

            # Load to database
            data.to_sql(
                self.table_name,
                engine,
                if_exists=self.if_exists,
                index=False
            )

            self.logger.info(f"Successfully loaded data to {self.table_name}")
            return True

        except Exception as e:
            self.logger.error(f"Error loading data to database: {str(e)}")
            return False

    def validate_config(self) -> bool:
        """
        Validate the loader configuration.

        Returns:
            True if valid, False otherwise
        """
        if not self.connection_string:
            self.logger.error("connection_string must be specified")
            return False

        if not self.table_name:
            self.logger.error("table_name must be specified")
            return False

        if self.if_exists not in ["fail", "replace", "append"]:
            self.logger.error("if_exists must be 'fail', 'replace', or 'append'")
            return False

        return True

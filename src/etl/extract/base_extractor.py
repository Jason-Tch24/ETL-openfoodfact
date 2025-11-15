"""
Base Extractor Class
Template for all data extraction operations
"""

from abc import ABC, abstractmethod
from typing import Any, Dict, Optional
import logging


class BaseExtractor(ABC):
    """
    Abstract base class for all extractors.
    Defines the interface for data extraction operations.
    """

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the extractor with configuration.

        Args:
            config: Configuration dictionary for the extractor
        """
        self.config = config or {}
        self.logger = logging.getLogger(self.__class__.__name__)

    @abstractmethod
    def extract(self) -> Any:
        """
        Extract data from the source.

        Returns:
            Extracted data in the appropriate format
        """
        pass

    def validate_config(self) -> bool:
        """
        Validate the configuration.

        Returns:
            True if configuration is valid, False otherwise
        """
        return True

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(config={self.config})"

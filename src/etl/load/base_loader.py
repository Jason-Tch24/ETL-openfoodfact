"""
Base Loader Class
Template for all data loading operations
"""

from abc import ABC, abstractmethod
from typing import Any, Dict, Optional
import logging


class BaseLoader(ABC):
    """
    Abstract base class for all loaders.
    Defines the interface for data loading operations.
    """

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the loader with configuration.

        Args:
            config: Configuration dictionary for the loader
        """
        self.config = config or {}
        self.logger = logging.getLogger(self.__class__.__name__)

    @abstractmethod
    def load(self, data: Any) -> bool:
        """
        Load data to the destination.

        Args:
            data: Data to load

        Returns:
            True if successful, False otherwise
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

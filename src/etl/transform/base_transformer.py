"""
Base Transformer Class
Template for all data transformation operations
"""

from abc import ABC, abstractmethod
from typing import Any, Dict, Optional
import logging


class BaseTransformer(ABC):
    """
    Abstract base class for all transformers.
    Defines the interface for data transformation operations.
    """

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the transformer with configuration.

        Args:
            config: Configuration dictionary for the transformer
        """
        self.config = config or {}
        self.logger = logging.getLogger(self.__class__.__name__)

    @abstractmethod
    def transform(self, data: Any) -> Any:
        """
        Transform the input data.

        Args:
            data: Input data to transform

        Returns:
            Transformed data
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

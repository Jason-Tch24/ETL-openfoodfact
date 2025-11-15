"""
ETL Pipeline
Main orchestrator for the ETL process
"""

from typing import Any, Dict, Optional
import logging
from src.etl.extract.base_extractor import BaseExtractor
from src.etl.transform.base_transformer import BaseTransformer
from src.etl.load.base_loader import BaseLoader


class ETLPipeline:
    """
    Main ETL Pipeline class.
    Orchestrates the Extract, Transform, and Load operations.
    """

    def __init__(
        self,
        extractor: BaseExtractor,
        transformer: BaseTransformer,
        loader: BaseLoader,
        config: Optional[Dict[str, Any]] = None
    ):
        """
        Initialize the ETL pipeline.

        Args:
            extractor: Instance of a data extractor
            transformer: Instance of a data transformer
            loader: Instance of a data loader
            config: Optional pipeline configuration
        """
        self.extractor = extractor
        self.transformer = transformer
        self.loader = loader
        self.config = config or {}
        self.logger = logging.getLogger(self.__class__.__name__)

    def run(self, **kwargs) -> bool:
        """
        Run the complete ETL pipeline.

        Args:
            **kwargs: Additional arguments to pass to the extractor

        Returns:
            True if pipeline completed successfully, False otherwise
        """
        try:
            self.logger.info("=" * 50)
            self.logger.info("Starting ETL Pipeline")
            self.logger.info("=" * 50)

            # Validate configurations
            if not self._validate_components():
                self.logger.error("Component validation failed")
                return False

            # Extract
            self.logger.info("Phase 1: Extract")
            raw_data = self.extractor.extract(**kwargs)
            self.logger.info(f"Extraction complete: {self._get_data_size(raw_data)} items")

            # Transform
            self.logger.info("Phase 2: Transform")
            transformed_data = self.transformer.transform(raw_data)
            self.logger.info(
                f"Transformation complete: "
                f"{self._get_data_size(transformed_data)} items"
            )

            # Load
            self.logger.info("Phase 3: Load")
            success = self.loader.load(transformed_data)

            if success:
                self.logger.info("=" * 50)
                self.logger.info("ETL Pipeline completed successfully")
                self.logger.info("=" * 50)
            else:
                self.logger.error("Load phase failed")

            return success

        except Exception as e:
            self.logger.error(
                f"ETL Pipeline failed: {str(e)}", exc_info=True
            )
            return False

    def _validate_components(self) -> bool:
        """
        Validate all pipeline components.

        Returns:
            True if all components are valid, False otherwise
        """
        components = [
            ("Extractor", self.extractor),
            ("Transformer", self.transformer),
            ("Loader", self.loader)
        ]

        for name, component in components:
            if not component.validate_config():
                self.logger.error(f"{name} configuration is invalid")
                return False

        return True

    def _get_data_size(self, data: Any) -> int:
        """
        Get the size of the data.

        Args:
            data: Data object

        Returns:
            Size of the data
        """
        if hasattr(data, '__len__'):
            return len(data)
        return 0

    def __repr__(self) -> str:
        return (
            f"ETLPipeline(\n"
            f"  extractor={self.extractor},\n"
            f"  transformer={self.transformer},\n"
            f"  loader={self.loader}\n"
            f")"
        )

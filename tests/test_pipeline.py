"""
Test Suite for Pipeline
"""

from unittest.mock import Mock
from src.etl.pipeline import ETLPipeline
from src.etl.extract.base_extractor import BaseExtractor
from src.etl.transform.base_transformer import BaseTransformer
from src.etl.load.base_loader import BaseLoader


class TestETLPipeline:
    """Test cases for ETLPipeline"""

    def test_init(self):
        extractor = Mock(spec=BaseExtractor)
        transformer = Mock(spec=BaseTransformer)
        loader = Mock(spec=BaseLoader)

        pipeline = ETLPipeline(extractor, transformer, loader)

        assert pipeline.extractor == extractor
        assert pipeline.transformer == transformer
        assert pipeline.loader == loader

    def test_run_success(self):
        # Create mocks
        extractor = Mock(spec=BaseExtractor)
        transformer = Mock(spec=BaseTransformer)
        loader = Mock(spec=BaseLoader)

        # Configure mocks
        extractor.validate_config.return_value = True
        extractor.extract.return_value = [{"id": 1}, {"id": 2}]

        transformer.validate_config.return_value = True
        transformer.transform.return_value = [{"id": 1}, {"id": 2}]

        loader.validate_config.return_value = True
        loader.load.return_value = True

        # Create and run pipeline
        pipeline = ETLPipeline(extractor, transformer, loader)
        result = pipeline.run()

        # Verify
        assert result is True
        extractor.extract.assert_called_once()
        transformer.transform.assert_called_once()
        loader.load.assert_called_once()

    def test_run_validation_failure(self):
        extractor = Mock(spec=BaseExtractor)
        transformer = Mock(spec=BaseTransformer)
        loader = Mock(spec=BaseLoader)

        # Make validation fail
        extractor.validate_config.return_value = False

        pipeline = ETLPipeline(extractor, transformer, loader)
        result = pipeline.run()

        # Verify pipeline failed and didn't proceed
        assert result is False
        extractor.extract.assert_not_called()

    def test_run_load_failure(self):
        extractor = Mock(spec=BaseExtractor)
        transformer = Mock(spec=BaseTransformer)
        loader = Mock(spec=BaseLoader)

        # Configure mocks
        extractor.validate_config.return_value = True
        extractor.extract.return_value = [{"id": 1}]

        transformer.validate_config.return_value = True
        transformer.transform.return_value = [{"id": 1}]

        loader.validate_config.return_value = True
        loader.load.return_value = False  # Load fails

        pipeline = ETLPipeline(extractor, transformer, loader)
        result = pipeline.run()

        assert result is False

    def test_get_data_size(self):
        extractor = Mock(spec=BaseExtractor)
        transformer = Mock(spec=BaseTransformer)
        loader = Mock(spec=BaseLoader)

        pipeline = ETLPipeline(extractor, transformer, loader)

        assert pipeline._get_data_size([1, 2, 3]) == 3
        assert pipeline._get_data_size([]) == 0
        assert pipeline._get_data_size("test") == 4

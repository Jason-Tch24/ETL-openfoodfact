"""
Test Suite for Extract Module
"""

from src.etl.extract.base_extractor import BaseExtractor
from src.etl.extract.openfoodfacts_extractor import OpenFoodFactsExtractor


class ConcreteExtractor(BaseExtractor):
    """Concrete implementation for testing"""
    def extract(self):
        return [{"id": 1}, {"id": 2}]


class TestBaseExtractor:
    """Test cases for BaseExtractor"""

    def test_init_with_config(self):
        config = {"key": "value"}
        extractor = ConcreteExtractor(config)
        assert extractor.config == config

    def test_init_without_config(self):
        extractor = ConcreteExtractor()
        assert extractor.config == {}

    def test_validate_config(self):
        extractor = ConcreteExtractor()
        assert extractor.validate_config() is True

    def test_repr(self):
        config = {"key": "value"}
        extractor = ConcreteExtractor(config)
        assert "ConcreteExtractor" in repr(extractor)


class TestOpenFoodFactsExtractor:
    """Test cases for OpenFoodFactsExtractor"""

    def test_init_default(self):
        extractor = OpenFoodFactsExtractor()
        assert extractor.page_size == 100
        assert extractor.max_pages == 1
        assert extractor.api_url == OpenFoodFactsExtractor.BASE_URL

    def test_init_with_config(self):
        config = {
            "page_size": 50,
            "max_pages": 5,
            "api_url": "https://custom.url"
        }
        extractor = OpenFoodFactsExtractor(config)
        assert extractor.page_size == 50
        assert extractor.max_pages == 5
        assert extractor.api_url == "https://custom.url"

    def test_validate_config_valid(self):
        extractor = OpenFoodFactsExtractor({
            "page_size": 50,
            "max_pages": 2
        })
        assert extractor.validate_config() is True

    def test_validate_config_invalid_page_size(self):
        extractor = OpenFoodFactsExtractor({
            "page_size": 0,
            "max_pages": 2
        })
        assert extractor.validate_config() is False

    def test_validate_config_invalid_max_pages(self):
        extractor = OpenFoodFactsExtractor({
            "page_size": 50,
            "max_pages": -1
        })
        assert extractor.validate_config() is False

"""
Test Suite for Transform Module
"""

import pandas as pd
from src.etl.transform.base_transformer import BaseTransformer
from src.etl.transform.openfoodfacts_transformer import OpenFoodFactsTransformer


class ConcreteTransformer(BaseTransformer):
    """Concrete implementation for testing"""
    def transform(self, data):
        return data


class TestBaseTransformer:
    """Test cases for BaseTransformer"""

    def test_init_with_config(self):
        config = {"key": "value"}
        transformer = ConcreteTransformer(config)
        assert transformer.config == config

    def test_init_without_config(self):
        transformer = ConcreteTransformer()
        assert transformer.config == {}

    def test_validate_config(self):
        transformer = ConcreteTransformer()
        assert transformer.validate_config() is True

    def test_repr(self):
        config = {"key": "value"}
        transformer = ConcreteTransformer(config)
        assert "ConcreteTransformer" in repr(transformer)


class TestOpenFoodFactsTransformer:
    """Test cases for OpenFoodFactsTransformer"""

    def test_init_default(self):
        transformer = OpenFoodFactsTransformer()
        assert transformer.remove_incomplete is True
        assert isinstance(transformer.required_fields, list)

    def test_init_with_config(self):
        config = {
            "remove_incomplete": False,
            "required_fields": ["code", "name"]
        }
        transformer = OpenFoodFactsTransformer(config)
        assert transformer.remove_incomplete is False
        assert transformer.required_fields == ["code", "name"]

    def test_transform_empty_data(self):
        transformer = OpenFoodFactsTransformer()
        result = transformer.transform([])
        assert isinstance(result, pd.DataFrame)
        assert len(result) == 0

    def test_transform_with_data(self):
        data = [
            {
                "code": "123",
                "product_name": "Product 1",
                "brands": "Brand A"
            },
            {
                "code": "456",
                "product_name": "Product 2",
                "brands": "Brand B"
            }
        ]
        transformer = OpenFoodFactsTransformer()
        result = transformer.transform(data)
        assert isinstance(result, pd.DataFrame)
        assert len(result) == 2

    def test_transform_removes_duplicates(self):
        data = [
            {"code": "123", "product_name": "Product 1"},
            {"code": "123", "product_name": "Product 1 Duplicate"},
        ]
        transformer = OpenFoodFactsTransformer()
        result = transformer.transform(data)
        assert len(result) == 1

    def test_transform_removes_incomplete(self):
        data = [
            {"code": "123", "product_name": "Product 1"},
            {"code": "456", "product_name": None},
            {"code": None, "product_name": "Product 3"}
        ]
        transformer = OpenFoodFactsTransformer({"remove_incomplete": True})
        result = transformer.transform(data)
        assert len(result) == 1

    def test_validate_config_valid(self):
        transformer = OpenFoodFactsTransformer({
            "required_fields": ["code", "name"]
        })
        assert transformer.validate_config() is True

    def test_validate_config_invalid(self):
        transformer = OpenFoodFactsTransformer({
            "required_fields": "not a list"
        })
        assert transformer.validate_config() is False

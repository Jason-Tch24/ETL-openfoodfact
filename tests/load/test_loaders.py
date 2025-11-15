"""
Test Suite for Load Module
"""

import pandas as pd
import os
import tempfile
from src.etl.load.base_loader import BaseLoader
from src.etl.load.csv_loader import CSVLoader


class ConcreteLoader(BaseLoader):
    """Concrete implementation for testing"""
    def load(self, data):
        return True


class TestBaseLoader:
    """Test cases for BaseLoader"""

    def test_init_with_config(self):
        config = {"key": "value"}
        loader = ConcreteLoader(config)
        assert loader.config == config

    def test_init_without_config(self):
        loader = ConcreteLoader()
        assert loader.config == {}

    def test_validate_config(self):
        loader = ConcreteLoader()
        assert loader.validate_config() is True

    def test_repr(self):
        config = {"key": "value"}
        loader = ConcreteLoader(config)
        assert "ConcreteLoader" in repr(loader)


class TestCSVLoader:
    """Test cases for CSVLoader"""

    def test_init_default(self):
        loader = CSVLoader()
        assert loader.output_path == "data/processed/output.csv"
        assert loader.index is False
        assert loader.encoding == "utf-8"

    def test_init_with_config(self):
        config = {
            "output_path": "/tmp/test.csv",
            "index": True,
            "encoding": "latin1"
        }
        loader = CSVLoader(config)
        assert loader.output_path == "/tmp/test.csv"
        assert loader.index is True
        assert loader.encoding == "latin1"

    def test_load_success(self):
        with tempfile.NamedTemporaryFile(mode='w', delete=False, suffix='.csv') as f:
            temp_path = f.name

        try:
            df = pd.DataFrame({
                "col1": [1, 2, 3],
                "col2": ["a", "b", "c"]
            })

            loader = CSVLoader({"output_path": temp_path})
            result = loader.load(df)

            assert result is True
            assert os.path.exists(temp_path)

            # Verify the file content
            loaded_df = pd.read_csv(temp_path)
            assert len(loaded_df) == 3

        finally:
            if os.path.exists(temp_path):
                os.remove(temp_path)

    def test_validate_config_valid(self):
        loader = CSVLoader({"output_path": "/tmp/test.csv"})
        assert loader.validate_config() is True

    def test_validate_config_no_path(self):
        loader = CSVLoader({"output_path": ""})
        assert loader.validate_config() is False

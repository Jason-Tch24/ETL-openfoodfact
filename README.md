# ETL Pipeline for OpenFoodFacts

A modular ETL (Extract, Transform, Load) pipeline for processing OpenFoodFacts product data.

## Overview

This project provides a flexible and extensible framework for extracting product data from the OpenFoodFacts API, transforming it according to business rules, and loading it into various destinations (CSV, databases, etc.).

## Features

- **Modular Architecture**: Separate components for Extract, Transform, and Load operations
- **Extensible**: Easy to add new extractors, transformers, and loaders
- **Configurable**: YAML-based configuration with environment variable support
- **Logging**: Comprehensive logging for debugging and monitoring
- **Type Safety**: Type hints throughout the codebase
- **Error Handling**: Robust error handling and validation

## Project Structure

```
ETL-openfoodfact/
├── config/
│   └── config.yaml          # Configuration file
├── data/
│   ├── raw/                 # Raw extracted data
│   ├── processed/           # Transformed data
│   └── temp/                # Temporary files
├── logs/                    # Log files
├── src/
│   ├── etl/
│   │   ├── extract/         # Extractors
│   │   │   ├── base_extractor.py
│   │   │   └── openfoodfacts_extractor.py
│   │   ├── transform/       # Transformers
│   │   │   ├── base_transformer.py
│   │   │   └── openfoodfacts_transformer.py
│   │   ├── load/            # Loaders
│   │   │   ├── base_loader.py
│   │   │   ├── csv_loader.py
│   │   │   └── database_loader.py
│   │   └── pipeline.py      # Pipeline orchestrator
│   └── utils/
│       ├── config.py        # Configuration manager
│       └── logger.py        # Logging setup
├── tests/                   # Test files
├── main.py                  # Entry point
├── requirements.txt         # Python dependencies
└── README.md
```

## Installation

1. Clone the repository:
```bash
git clone https://github.com/Jason-Tch24/ETL-openfoodfact.git
cd ETL-openfoodfact
```

2. Install dependencies:
```bash
pip install -r requirements.txt
```

3. (Optional) Configure environment variables:
```bash
cp .env.example .env
# Edit .env with your configuration
```

## Configuration

Edit `config/config.yaml` to customize the ETL pipeline:

- **Extractor**: Configure API endpoint, page size, and number of pages
- **Transformer**: Define required fields and data cleaning rules
- **Loader**: Set output destination (CSV file or database)

## Usage

### Basic Usage

Run the ETL pipeline with default configuration:

```bash
python main.py
```

### Advanced Usage

#### Custom Configuration

Create a custom configuration file and specify it in your code:

```python
from src.utils.config import ConfigManager
config = ConfigManager("config/my_config.yaml")
```

#### Using Different Components

**Extract from OpenFoodFacts API:**
```python
from src.etl.extract.openfoodfacts_extractor import OpenFoodFactsExtractor

extractor = OpenFoodFactsExtractor({
    "page_size": 50,
    "max_pages": 5
})
data = extractor.extract(search_query="chocolate")
```

**Transform Data:**
```python
from src.etl.transform.openfoodfacts_transformer import OpenFoodFactsTransformer

transformer = OpenFoodFactsTransformer({
    "remove_incomplete": True
})
df = transformer.transform(data)
```

**Load to CSV:**
```python
from src.etl.load.csv_loader import CSVLoader

loader = CSVLoader({
    "output_path": "data/processed/products.csv"
})
loader.load(df)
```

**Load to Database:**
```python
from src.etl.load.database_loader import DatabaseLoader

loader = DatabaseLoader({
    "connection_string": "postgresql://user:pass@localhost/db",
    "table_name": "products",
    "if_exists": "replace"
})
loader.load(df)
```

### Complete Pipeline

```python
from src.etl.pipeline import ETLPipeline
from src.etl.extract.openfoodfacts_extractor import OpenFoodFactsExtractor
from src.etl.transform.openfoodfacts_transformer import OpenFoodFactsTransformer
from src.etl.load.csv_loader import CSVLoader

# Initialize components
extractor = OpenFoodFactsExtractor({"page_size": 20, "max_pages": 2})
transformer = OpenFoodFactsTransformer({"remove_incomplete": True})
loader = CSVLoader({"output_path": "data/processed/products.csv"})

# Create and run pipeline
pipeline = ETLPipeline(extractor, transformer, loader)
success = pipeline.run(search_query="organic")
```

## Extending the Pipeline

### Creating a Custom Extractor

```python
from src.etl.extract.base_extractor import BaseExtractor

class MyExtractor(BaseExtractor):
    def extract(self):
        # Your extraction logic
        return data
```

### Creating a Custom Transformer

```python
from src.etl.transform.base_transformer import BaseTransformer

class MyTransformer(BaseTransformer):
    def transform(self, data):
        # Your transformation logic
        return transformed_data
```

### Creating a Custom Loader

```python
from src.etl.load.base_loader import BaseLoader

class MyLoader(BaseLoader):
    def load(self, data):
        # Your loading logic
        return True
```

## Testing

Run tests with pytest:

```bash
pytest tests/
```

Run with coverage:

```bash
pytest --cov=src tests/
```

## Logging

Logs are stored in the `logs/` directory. Each run creates a timestamped log file.

Configure logging level in `config/config.yaml`:
- DEBUG: Detailed information for debugging
- INFO: General information about pipeline execution
- WARNING: Warning messages
- ERROR: Error messages
- CRITICAL: Critical errors

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Run tests
5. Submit a pull request

## License

This project is open source and available under the MIT License.

## Resources

- [OpenFoodFacts API Documentation](https://wiki.openfoodfacts.org/API)
- [OpenFoodFacts Website](https://world.openfoodfacts.org/)

## Support

For issues and questions, please open an issue on GitHub.
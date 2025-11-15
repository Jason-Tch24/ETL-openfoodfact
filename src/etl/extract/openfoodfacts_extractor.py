"""
OpenFoodFacts API Extractor
Extracts data from the OpenFoodFacts API
"""

from typing import Any, Dict, List, Optional
import requests
from .base_extractor import BaseExtractor


class OpenFoodFactsExtractor(BaseExtractor):
    """
    Extractor for OpenFoodFacts API.
    Fetches product data from the OpenFoodFacts database.
    """

    BASE_URL = "https://world.openfoodfacts.org"

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize the OpenFoodFacts extractor.

        Args:
            config: Configuration dictionary containing:
                - api_url: Base URL for the API (optional)
                - page_size: Number of products per page
                - max_pages: Maximum number of pages to fetch
        """
        super().__init__(config)
        self.api_url = self.config.get("api_url", self.BASE_URL)
        self.page_size = self.config.get("page_size", 100)
        self.max_pages = self.config.get("max_pages", 1)

    def extract(self, search_query: Optional[str] = None) -> List[Dict[str, Any]]:
        """
        Extract product data from OpenFoodFacts.

        Args:
            search_query: Optional search query to filter products

        Returns:
            List of product dictionaries
        """
        self.logger.info("Starting data extraction from OpenFoodFacts")
        products = []

        try:
            for page in range(1, self.max_pages + 1):
                self.logger.info(f"Fetching page {page}/{self.max_pages}")
                page_products = self._fetch_page(page, search_query)
                products.extend(page_products)

            self.logger.info(f"Successfully extracted {len(products)} products")
            return products

        except Exception as e:
            self.logger.error(f"Error during extraction: {str(e)}")
            raise

    def _fetch_page(self, page: int, search_query: Optional[str] = None) -> List[Dict[str, Any]]:
        """
        Fetch a single page of products.

        Args:
            page: Page number to fetch
            search_query: Optional search query

        Returns:
            List of products from the page
        """
        endpoint = f"{self.api_url}/cgi/search.pl"
        params = {
            "action": "process",
            "json": 1,
            "page": page,
            "page_size": self.page_size,
        }

        if search_query:
            params["search_terms"] = search_query

        response = requests.get(endpoint, params=params, timeout=30)
        response.raise_for_status()

        data = response.json()
        return data.get("products", [])

    def validate_config(self) -> bool:
        """
        Validate the extractor configuration.

        Returns:
            True if valid, False otherwise
        """
        if self.page_size <= 0:
            self.logger.error("page_size must be positive")
            return False

        if self.max_pages <= 0:
            self.logger.error("max_pages must be positive")
            return False

        return True

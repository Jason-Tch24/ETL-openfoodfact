"""
Configuration Manager
Handles loading and managing configuration
"""

import os
import yaml
import json
from typing import Any, Dict
from dotenv import load_dotenv


class ConfigManager:
    """
    Configuration manager for the ETL pipeline.
    Loads configuration from YAML files and environment variables.
    """

    def __init__(self, config_file: str = None):
        """
        Initialize the configuration manager.

        Args:
            config_file: Path to the configuration file (YAML or JSON)
        """
        self.config = {}
        self.config_file = config_file

        # Load environment variables
        load_dotenv()

        # Load configuration file if provided
        if config_file and os.path.exists(config_file):
            self.load_config_file(config_file)

    def load_config_file(self, config_file: str) -> None:
        """
        Load configuration from a file.

        Args:
            config_file: Path to the configuration file
        """
        with open(config_file, 'r') as f:
            if config_file.endswith('.yaml') or config_file.endswith('.yml'):
                self.config = yaml.safe_load(f)
            elif config_file.endswith('.json'):
                self.config = json.load(f)
            else:
                raise ValueError(f"Unsupported config file format: {config_file}")

    def get(self, key: str, default: Any = None) -> Any:
        """
        Get a configuration value.

        Args:
            key: Configuration key (supports dot notation for nested keys)
            default: Default value if key not found

        Returns:
            Configuration value or default
        """
        # Check environment variable first
        env_key = key.upper().replace('.', '_')
        env_value = os.getenv(env_key)
        if env_value is not None:
            return env_value

        # Check configuration file
        keys = key.split('.')
        value = self.config
        for k in keys:
            if isinstance(value, dict):
                value = value.get(k)
            else:
                return default

        return value if value is not None else default

    def set(self, key: str, value: Any) -> None:
        """
        Set a configuration value.

        Args:
            key: Configuration key (supports dot notation for nested keys)
            value: Value to set
        """
        keys = key.split('.')
        config = self.config

        for k in keys[:-1]:
            if k not in config:
                config[k] = {}
            config = config[k]

        config[keys[-1]] = value

    def get_all(self) -> Dict[str, Any]:
        """
        Get all configuration values.

        Returns:
            Complete configuration dictionary
        """
        return self.config

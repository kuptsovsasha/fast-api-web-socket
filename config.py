"""Application configuration settings."""

from functools import lru_cache
from typing import Optional

from pydantic import ConfigDict
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Base settings loaded from environment."""

    ENV_STATE: Optional[str] = None

    model_config = ConfigDict(env_file=".env", extra="ignore")


class GlobalConfig(Settings):
    """Global configuration with common settings."""

    # Application
    APP_NAME: str = "FastAPI WebSocket Service"
    DEBUG: bool = False
    SECRET_KEY: Optional[str] = None

    # WebSocket settings
    WS_SHUTDOWN_TIMEOUT: int

    # Storage settings
    STORAGE_DIR: str = "storage"

    # Logging
    LOG_LEVEL: str = "INFO"

    model_config = ConfigDict(extra="ignore")


class TestConfig(GlobalConfig):
    """Test environment configuration."""

    DEBUG: bool = True
    LOG_LEVEL: str = "DEBUG"
    STORAGE_DIR: str = "storage_test"
    WS_SHUTDOWN_TIMEOUT: int = 20

    model_config = ConfigDict(env_prefix="TEST_", extra="ignore")


class DevConfig(GlobalConfig):
    """Development environment configuration."""

    DEBUG: bool = True
    LOG_LEVEL: str = "DEBUG"
    WS_SHUTDOWN_TIMEOUT: int = 30

    model_config = ConfigDict(env_prefix="DEV_", extra="ignore")


class ProdConfig(GlobalConfig):
    """Production environment configuration."""

    DEBUG: bool = False
    LOG_LEVEL: str = "WARNING"
    WS_SHUTDOWN_TIMEOUT: int = 1800
    model_config = ConfigDict(env_prefix="PROD_", extra="ignore")


@lru_cache()
def get_config() -> GlobalConfig:
    """
    Get configuration based on environment state.

    Returns:
        Configuration instance based on ENV_STATE
    """
    configs = {
        "dev": DevConfig(),
        "test": TestConfig(),
        "prod": ProdConfig(),
    }
    return configs.get(Settings().ENV_STATE, DevConfig())

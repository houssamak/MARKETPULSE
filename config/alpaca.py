"""Read the configuration shared by the MarketPulse Alpaca checks."""

import os
from dataclasses import dataclass, field
from pathlib import Path

from alpaca.data.enums import DataFeed
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SYMBOLS = ("AAPL", "MSFT", "NVDA")


class ConfigurationError(ValueError):
    """Report invalid configuration without including any secret values."""


@dataclass(frozen=True)
class AlpacaSettings:
    """Credentials and the configured market data feed."""

    api_key: str = field(repr=False)
    secret_key: str = field(repr=False)
    feed: DataFeed


def load_settings(env_file: Path = PROJECT_ROOT / ".env") -> AlpacaSettings:
    """Load local defaults, then require both credentials and the IEX feed."""
    load_dotenv(env_file, override=False, interpolate=False)
    key_names = ("ALPACA_API_KEY", "ALPACA_SECRET_KEY")
    api_key, secret_key = (os.getenv(name, "").strip() for name in key_names)
    missing = [
        name for name, value in zip(key_names, (api_key, secret_key)) if not value
    ]
    if missing:
        raise ConfigurationError(f"Identifiants Alpaca manquants ({', '.join(missing)}).")

    if os.getenv("ALPACA_DATA_FEED", "iex").strip().lower() != DataFeed.IEX.value:
        raise ConfigurationError("Le flux de la phase 1 doit être ALPACA_DATA_FEED=iex.")
    return AlpacaSettings(api_key=api_key, secret_key=secret_key, feed=DataFeed.IEX)

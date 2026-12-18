"""Wire values used by MarketPulse v1."""

from enum import StrEnum


class DataProvider(StrEnum):
    ALPACA = "alpaca"


class DataFeed(StrEnum):
    IEX = "iex"


class AcquisitionMode(StrEnum):
    HISTORICAL = "historical"
    LIVE = "live"
    REPLAY = "replay"


class EventType(StrEnum):
    BAR = "bar"
    UPDATED_BAR = "updated_bar"


class QualityStatus(StrEnum):
    VALID = "valid"
    INVALID = "invalid"


class AssetClass(StrEnum):
    US_EQUITY = "us_equity"

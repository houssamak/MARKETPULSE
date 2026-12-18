"""Validated minute bars and their acquisition-independent identity."""

from datetime import datetime
from typing import Annotated, Self

from pydantic import Field, field_validator, model_validator

from .common import SourceMetadata, Symbol, UtcTimestamp
from .enums import DataFeed

Price = Annotated[float, Field(strict=True, gt=0, allow_inf_nan=False)]
Count = Annotated[int, Field(strict=True, ge=0, le=2**63 - 1)]


class MarketBar(SourceMetadata):
    """One normalized observation at the UTC start of a minute."""

    symbol: Symbol
    timestamp: UtcTimestamp
    open: Price
    high: Price
    low: Price
    close: Price
    volume: Count
    trade_count: Count | None = None
    vwap: Price | None = None

    @field_validator("timestamp")
    @classmethod
    def require_minute_start(cls, value: datetime) -> datetime:
        """Reject off-grid times without rounding the observation."""
        if value.second or value.microsecond:
            raise ValueError("Expected the start of a UTC minute")
        return value

    @model_validator(mode="after")
    def validate_range(self) -> Self:
        """Enforce intrabar bounds without filtering large market movements."""
        if self.high < self.low:
            raise ValueError("high must be at least low")
        if not self.low <= self.open <= self.high:
            raise ValueError("open outside low/high range")
        if not self.low <= self.close <= self.high:
            raise ValueError("close outside low/high range")
        return self

    @property
    def business_key(self) -> tuple[str, datetime, DataFeed]:
        """Identify a candle across acquisition modes and corrections."""
        return self.symbol, self.timestamp, self.feed

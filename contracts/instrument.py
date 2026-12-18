"""US equity reference data."""

from typing import Literal

from pydantic import StrictBool

from .common import Contract, Symbol, Text
from .enums import AssetClass


class Instrument(Contract):
    """Unknown reference attributes are explicitly nullable."""

    symbol: Symbol
    company_name: Text | None = None
    sector: Text | None = None
    exchange: Text | None = None
    asset_class: AssetClass = AssetClass.US_EQUITY
    currency: Literal["USD"] = "USD"
    is_active: StrictBool | None = None

"""Shared field constraints and source metadata."""

import re
from datetime import UTC, datetime
from typing import Annotated, Literal

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    StringConstraints,
)

from .enums import AcquisitionMode, DataFeed, DataProvider, EventType


def check_datetime_input(value: object) -> object:
    """Reject ambiguous epochs and precision Spark cannot represent losslessly."""
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str) or not re.match(r"^\d{4}-\d{2}-\d{2}[Tt ]", value):
        raise ValueError("Expected an ISO timestamp with an explicit time zone")
    if re.search(r"[.,]\d{7}", value):
        raise ValueError("Timestamps support at most six fractional digits")
    return value


def as_utc(value: datetime) -> datetime:
    """Preserve the instant and express it in UTC."""
    return value.astimezone(UTC)


UtcTimestamp = Annotated[
    AwareDatetime, BeforeValidator(check_datetime_input), AfterValidator(as_utc)
]
Symbol = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, to_upper=True)]
Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
SchemaVersion = Literal["1.0.0"]


class Contract(BaseModel):
    """Reject unknown fields and non-finite numbers outside raw text."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, frozen=True)


class SourceMetadata(Contract):
    """Provenance shared by normalized bars and transport envelopes."""

    provider: DataProvider
    feed: DataFeed
    acquisition_mode: AcquisitionMode
    event_type: EventType
    received_at: UtcTimestamp
    schema_version: SchemaVersion

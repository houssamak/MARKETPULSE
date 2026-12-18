"""Rejected records retained for later inspection."""

from typing import Self
from uuid import UUID

from pydantic import Field, model_validator

from .common import Contract, SchemaVersion, Text, UtcTimestamp
from .enums import AcquisitionMode, DataFeed


class QuarantineRecord(Contract):
    """Preserve the original text and the ordered list of rejection reasons."""

    quarantine_id: UUID
    event_id: UUID | None = None
    raw_payload: str
    source: Text
    feed: DataFeed | None = None
    acquisition_mode: AcquisitionMode | None = None
    rejected_at: UtcTimestamp
    validation_stage: Text
    error_codes: list[Text] = Field(min_length=1)
    error_messages: list[Text] = Field(min_length=1)
    schema_version: SchemaVersion

    @model_validator(mode="after")
    def match_errors(self) -> Self:
        """Each code has one message at the same position."""
        if len(self.error_codes) != len(self.error_messages):
            raise ValueError("Expected one message per error code")
        return self

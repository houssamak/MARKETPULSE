"""Kafka wire contract for raw provider events."""

from uuid import UUID

from pydantic import JsonValue, TypeAdapter

from .common import SourceMetadata, Symbol

_symbol = TypeAdapter(Symbol)


class MarketEventEnvelope(SourceMetadata):
    """Keep arbitrary JSON or undecodable JSON text apart from validated metadata."""

    event_id: UUID
    payload: JsonValue

    @property
    def kafka_key(self) -> bytes:
        """Encode the normalized symbol. Unroutable messages require quarantine."""
        if not isinstance(self.payload, dict):
            raise ValueError("Missing symbol for Kafka routing")
        symbol = self.payload.get("symbol", self.payload.get("S"))
        return _symbol.validate_python(symbol).encode("utf-8")

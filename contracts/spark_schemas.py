"""Spark storage schemas and Python-to-Spark scalar conversions."""

from enum import StrEnum
from uuid import UUID

from pyspark.sql.types import (
    ArrayType, BooleanType, DoubleType, IntegerType, LongType,
    StringType, StructField, StructType, TimestampType,
)

from .instrument import Instrument
from .market_bar import MarketBar
from .quarantine import QuarantineRecord

_SOURCE_FIELDS = [
    StructField("provider", StringType(), False),
    StructField("feed", StringType(), False),
    StructField("acquisition_mode", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("received_at", TimestampType(), False),
    StructField("schema_version", StringType(), False),
]

RAW_HISTORY = StructType([
    StructField("event_id", StringType(), False),
    StructField("raw_payload", StringType(), False),
    *_SOURCE_FIELDS,
])

RAW_STREAM = StructType([
    *RAW_HISTORY.fields,
    StructField("kafka_topic", StringType(), False),
    StructField("kafka_partition", IntegerType(), False),
    StructField("kafka_offset", LongType(), False),
    StructField("kafka_timestamp", TimestampType(), True),
])

MARKET_BARS = StructType([
    StructField("symbol", StringType(), False),
    StructField("timestamp", TimestampType(), False),
    StructField("open", DoubleType(), False),
    StructField("high", DoubleType(), False),
    StructField("low", DoubleType(), False),
    StructField("close", DoubleType(), False),
    StructField("volume", LongType(), False),
    StructField("trade_count", LongType(), True),
    StructField("vwap", DoubleType(), True),
    *_SOURCE_FIELDS,
    StructField("event_id", StringType(), True),
])

INSTRUMENTS = StructType([
    StructField("symbol", StringType(), False),
    StructField("company_name", StringType(), True),
    StructField("sector", StringType(), True),
    StructField("exchange", StringType(), True),
    StructField("asset_class", StringType(), False),
    StructField("currency", StringType(), False),
    StructField("is_active", BooleanType(), True),
])

QUARANTINE = StructType([
    StructField("quarantine_id", StringType(), False),
    StructField("event_id", StringType(), True),
    StructField("raw_payload", StringType(), False),
    StructField("source", StringType(), False),
    StructField("feed", StringType(), True),
    StructField("acquisition_mode", StringType(), True),
    StructField("rejected_at", TimestampType(), False),
    StructField("validation_stage", StringType(), False),
    StructField("error_codes", ArrayType(StringType(), containsNull=False), False),
    StructField("error_messages", ArrayType(StringType(), containsNull=False), False),
    StructField("schema_version", StringType(), False),
])


def spark_row(record: MarketBar | Instrument | QuarantineRecord) -> dict[str, object]:
    """Preserve aware datetimes and convert identifiers to plain Spark strings."""
    return {
        name: str(value) if isinstance(value, (StrEnum, UUID)) else value
        for name, value in record.model_dump().items()
    }

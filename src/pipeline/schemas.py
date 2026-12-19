"""Explicit expected schemas for DE-057 Travel feeds (Bronze & Silver contracts)."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql.types import StructType

BOOKING_EVENTS_FIELDS: list[tuple[str, str, bool]] = [
    ("event_id", "string", True),
    ("booking_id", "string", True),
    ("customer_id", "string", True),
    ("channel", "string", True),
    ("product_type", "string", True),
    ("origin_code", "string", True),
    ("destination_code", "string", True),
    ("partner_code", "string", True),
    ("booking_status", "string", True),
    ("fare_usd", "double", True),
    ("tax_usd", "double", True),
    ("currency", "string", True),
    ("event_ts", "string", True),
    ("departure_date", "string", True),
    ("schema_version", "string", True),
    ("batch_date", "string", True),
]

PARTNER_SETTLEMENTS_FIELDS: list[tuple[str, str, bool]] = [
    ("settlement_id", "string", True),
    ("booking_id", "string", True),
    ("partner_code", "string", True),
    ("partner_name", "string", True),
    ("invoice_date", "string", True),
    ("gross_amount_usd", "double", True),
    ("commission_usd", "double", True),
    ("net_payable_usd", "double", True),
    ("settlement_status", "string", True),
    ("batch_ts", "string", True),
    ("source_system", "string", True),
    ("batch_date", "string", True),
]

PIPELINE_CONFIG_FIELDS: list[tuple[str, str, bool]] = [
    ("feed_name", "string", False),
    ("file_format", "string", False),
    ("freshness_sla_minutes", "int", False),
    ("max_null_rate_pct", "double", False),
    ("max_duplicate_rate_pct", "double", False),
    ("volume_zscore_threshold", "double", False),
    ("fare_zscore_threshold", "double", False),
    ("owner_team", "string", False),
    ("downstream_gold_tables", "string", False),
]

DIM_PARTNERS_FIELDS: list[tuple[str, str, bool]] = [
    ("partner_code", "string", False),
    ("partner_name", "string", False),
    ("category", "string", False),
    ("partner_tier", "string", False),
    ("source_system", "string", False),
    ("default_commission_rate", "double", False),
    ("volume_weight", "double", False),
    ("sla_minutes", "int", False),
]


def to_spark_schema(fields: list[tuple[str, str, bool]]) -> "StructType":
    """Convert portable field definitions into a PySpark StructType."""
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    type_map = {
        "string": StringType(),
        "double": DoubleType(),
        "int": IntegerType(),
    }
    return StructType([StructField(name, type_map[dtype], nullable) for name, dtype, nullable in fields])

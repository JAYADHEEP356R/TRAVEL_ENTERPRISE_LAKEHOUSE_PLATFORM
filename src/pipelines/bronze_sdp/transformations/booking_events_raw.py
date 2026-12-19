"""Bronze Auto Loader streaming table for Travel booking_events (*.jsonl)."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

RAW_VOLUME_ROOT = spark.conf.get("de057.raw_volume_root", "/Volumes/jayadheep_r/bronze/raw_landing")

BOOKING_BUSINESS_COLS = [
    "event_id",
    "booking_id",
    "customer_id",
    "channel",
    "product_type",
    "origin_code",
    "destination_code",
    "partner_code",
    "booking_status",
    "fare_usd",
    "tax_usd",
    "currency",
    "event_ts",
    "departure_date",
    "schema_version",
    "batch_date",
]

BOOKING_EVENTS_AUTOLOADER_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("booking_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("product_type", StringType(), True),
        StructField("origin_code", StringType(), True),
        StructField("destination_code", StringType(), True),
        StructField("partner_code", StringType(), True),
        StructField("booking_status", StringType(), True),
        StructField("fare_usd", DoubleType(), True),
        StructField("tax_usd", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("event_ts", StringType(), True),
        StructField("departure_date", StringType(), True),
        StructField("schema_version", StringType(), True),
        StructField("batch_date", StringType(), True),
        StructField("_rescued_data", StringType(), True),
    ]
)


@dp.table(
    name="booking_events_raw",
    comment="Immutable Bronze Travel booking events ingested incrementally via SDP Auto Loader with rescued schema drift.",
    cluster_by=["batch_date", "partner_code"],
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
def booking_events_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("rescuedDataColumn", "_rescued_data")
        .option("cloudFiles.partitionColumns", "")
        .option("pathGlobFilter", "*.jsonl")
        .option("recursiveFileLookup", "true")
        .schema(BOOKING_EVENTS_AUTOLOADER_SCHEMA)
        .load(f"{RAW_VOLUME_ROOT}/booking_events")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_mod_ts", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn(
            "_record_hash",
            F.sha2(F.to_json(F.struct(*[F.col(c) for c in BOOKING_BUSINESS_COLS])), 256),
        )
    )

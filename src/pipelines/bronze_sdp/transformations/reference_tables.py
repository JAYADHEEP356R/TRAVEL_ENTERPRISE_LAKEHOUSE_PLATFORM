"""Bronze reference & metadata configuration Materialized Views."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

CATALOG = spark.conf.get("de057.catalog", "jayadheep_r")
RAW_VOLUME_ROOT = spark.conf.get("de057.raw_volume_root", "/Volumes/jayadheep_r/bronze/raw_landing")

PIPELINE_CONFIG_SCHEMA = StructType(
    [
        StructField("feed_name", StringType(), False),
        StructField("file_format", StringType(), False),
        StructField("freshness_sla_minutes", IntegerType(), False),
        StructField("max_null_rate_pct", DoubleType(), False),
        StructField("max_duplicate_rate_pct", DoubleType(), False),
        StructField("volume_zscore_threshold", DoubleType(), False),
        StructField("fare_zscore_threshold", DoubleType(), False),
        StructField("owner_team", StringType(), False),
        StructField("downstream_gold_tables", StringType(), False),
    ]
)

DIM_PARTNERS_SCHEMA = StructType(
    [
        StructField("partner_code", StringType(), False),
        StructField("partner_name", StringType(), False),
        StructField("category", StringType(), False),
        StructField("partner_tier", StringType(), False),
        StructField("source_system", StringType(), False),
        StructField("default_commission_rate", DoubleType(), False),
        StructField("volume_weight", DoubleType(), False),
        StructField("sla_minutes", IntegerType(), False),
    ]
)


@dp.materialized_view(
    name=f"{CATALOG}.ops.pipeline_config",
    comment="Metadata-driven SLA, DQ thresholds, and incident routing ownership per Travel feed.",
)
def pipeline_config():
    return (
        spark.read.format("csv")
        .option("header", "true")
        .schema(PIPELINE_CONFIG_SCHEMA)
        .load(f"{RAW_VOLUME_ROOT}/reference/partner_sla_master.csv")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_loaded_at", F.current_timestamp())
    )


@dp.materialized_view(
    name="dim_partners_raw",
    comment="Bronze reference table of Travel partners (airlines, hotels, car rentals, cruises).",
)
def dim_partners_raw():
    return (
        spark.read.format("csv")
        .option("header", "true")
        .schema(DIM_PARTNERS_SCHEMA)
        .load(f"{RAW_VOLUME_ROOT}/reference/dim_partners.csv")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_loaded_at", F.current_timestamp())
    )

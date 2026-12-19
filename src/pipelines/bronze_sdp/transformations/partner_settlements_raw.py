"""Bronze Auto Loader streaming table for Travel partner_settlements (*.csv)."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

RAW_VOLUME_ROOT = spark.conf.get("de057.raw_volume_root", "/Volumes/jayadheep_r/bronze/raw_landing")

SETTLEMENT_BUSINESS_COLS = [
    "settlement_id",
    "booking_id",
    "partner_code",
    "partner_name",
    "invoice_date",
    "gross_amount_usd",
    "commission_usd",
    "net_payable_usd",
    "settlement_status",
    "batch_ts",
    "source_system",
    "batch_date",
]

PARTNER_SETTLEMENTS_AUTOLOADER_SCHEMA = StructType(
    [
        StructField("settlement_id", StringType(), True),
        StructField("booking_id", StringType(), True),
        StructField("partner_code", StringType(), True),
        StructField("partner_name", StringType(), True),
        StructField("invoice_date", StringType(), True),
        StructField("gross_amount_usd", DoubleType(), True),
        StructField("commission_usd", DoubleType(), True),
        StructField("net_payable_usd", DoubleType(), True),
        StructField("settlement_status", StringType(), True),
        StructField("batch_ts", StringType(), True),
        StructField("source_system", StringType(), True),
        StructField("batch_date", StringType(), True),
        StructField("_rescued_data", StringType(), True),
    ]
)


@dp.table(
    name="partner_settlements_raw",
    comment="Immutable Bronze Travel partner settlement batches ingested incrementally via SDP Auto Loader.",
    cluster_by=["batch_date", "partner_code"],
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
def partner_settlements_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("rescuedDataColumn", "_rescued_data")
        .option("cloudFiles.partitionColumns", "")
        .option("pathGlobFilter", "*.csv")
        .option("recursiveFileLookup", "true")
        .schema(PARTNER_SETTLEMENTS_AUTOLOADER_SCHEMA)
        .load(f"{RAW_VOLUME_ROOT}/partner_settlements")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_mod_ts", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn(
            "_record_hash",
            F.sha2(F.to_json(F.struct(*[F.col(c) for c in SETTLEMENT_BUSINESS_COLS])), 256),
        )
    )

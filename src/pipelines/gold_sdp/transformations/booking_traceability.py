"""Gold Materialized View: End-to-End Record Traceability from Bronze to Gold."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("de057.catalog", "jayadheep_r")


@dp.materialized_view(
    name="booking_traceability",
    comment="One-row-per-booking lineage linking Silver booking, settlement reconciliation, and Bronze source hashes.",
    cluster_by=["batch_date", "partner_code"],
    table_properties={"quality": "gold"},
)
def booking_traceability():
    bookings = spark.read.table(f"{CATALOG}.silver.booking_events_clean").select(
        "booking_id",
        "event_id",
        "customer_id",
        "batch_date",
        "partner_code",
        "channel",
        "product_type",
        "origin_code",
        "destination_code",
        "booking_status",
        "fare_usd",
        "tax_usd",
        F.round(F.col("fare_usd") + F.col("tax_usd"), 2).alias("booking_gross_usd"),
        "event_ts_parsed",
        "_is_late_arrival",
        F.col("_source_file").alias("booking_source_file"),
        F.col("_record_hash").alias("booking_record_hash"),
    )

    settlements = spark.read.table(f"{CATALOG}.silver.partner_settlements_clean").select(
        "booking_id",
        "settlement_id",
        "settlement_status",
        "gross_amount_usd",
        "commission_usd",
        "net_payable_usd",
        "batch_ts_parsed",
        F.col("_source_file").alias("settlement_source_file"),
        F.col("_record_hash").alias("settlement_record_hash"),
    )

    partners = spark.read.table(f"{CATALOG}.silver.dim_partners").select("partner_code", "partner_name", "category")

    return (
        bookings.join(settlements, on="booking_id", how="left")
        .join(partners, on="partner_code", how="left")
        .withColumn(
            "fare_variance_usd",
            F.when(
                F.col("settlement_id").isNotNull(),
                F.round(F.col("booking_gross_usd") - F.col("gross_amount_usd"), 2),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "reconciliation_status",
            F.when(F.col("booking_status") == "CANCELLED", F.lit("CANCELLED_NO_SETTLEMENT"))
            .when(F.col("settlement_id").isNull(), F.lit("UNSETTLED_TIMING_LAG"))
            .when(F.abs(F.col("fare_variance_usd")) > 0.05, F.lit("VARIANCE_ALERT"))
            .otherwise(F.lit("MATCHED")),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )

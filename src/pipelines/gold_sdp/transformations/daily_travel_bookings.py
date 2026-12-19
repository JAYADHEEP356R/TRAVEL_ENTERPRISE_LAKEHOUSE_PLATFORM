"""Gold Materialized View: daily Travel booking KPIs by partner, channel, and product."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("de057.catalog", "jayadheep_r")


@dp.materialized_view(
    name="daily_travel_bookings",
    comment="Curated Gold daily Travel bookings and revenue KPIs by partner, channel, and product type.",
    cluster_by=["batch_date", "partner_code"],
    table_properties={"quality": "gold"},
)
def daily_travel_bookings():
    bookings = spark.read.table(f"{CATALOG}.silver.booking_events_clean")
    partners = spark.read.table(f"{CATALOG}.silver.dim_partners").select(
        "partner_code", "partner_name", "category", "partner_tier"
    )

    return (
        bookings.join(partners, on="partner_code", how="left")
        .groupBy(
            "batch_date",
            "partner_code",
            "partner_name",
            "category",
            "partner_tier",
            "channel",
            "product_type",
        )
        .agg(
            F.count("*").alias("total_bookings"),
            F.sum(F.when(F.col("booking_status") == "CONFIRMED", 1).otherwise(0)).alias("confirmed_bookings"),
            F.sum(F.when(F.col("booking_status") == "MODIFIED", 1).otherwise(0)).alias("modified_bookings"),
            F.sum(F.when(F.col("booking_status") == "CANCELLED", 1).otherwise(0)).alias("cancelled_bookings"),
            F.sum(F.when(F.col("_is_late_arrival"), 1).otherwise(0)).alias("late_arrival_bookings"),
            F.round(F.sum("fare_usd"), 2).alias("gross_fare_usd"),
            F.round(F.sum("tax_usd"), 2).alias("total_tax_usd"),
            F.round(F.sum(F.col("fare_usd") + F.col("tax_usd")), 2).alias("total_booking_value_usd"),
            F.round(F.avg("fare_usd"), 2).alias("avg_fare_usd"),
        )
        .withColumn(
            "cancellation_rate_pct",
            F.round((F.col("cancelled_bookings") * 100.0) / F.greatest(F.col("total_bookings"), F.lit(1)), 2),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )

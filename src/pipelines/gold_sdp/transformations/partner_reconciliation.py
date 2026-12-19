"""Gold Materialized View: Partner Booking-vs-Settlement Reconciliation & Revenue at Risk."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("de057.catalog", "jayadheep_r")


@dp.materialized_view(
    name="partner_reconciliation",
    comment="Gold financial reconciliation between Silver bookings, partner settlements, and quarantined exposure.",
    cluster_by=["batch_date", "partner_code"],
    table_properties={"quality": "gold"},
)
def partner_reconciliation():
    bookings = spark.read.table(f"{CATALOG}.silver.booking_events_clean").filter(
        F.col("booking_status") != "CANCELLED"
    )
    settlements = spark.read.table(f"{CATALOG}.silver.partner_settlements_clean")
    partners = spark.read.table(f"{CATALOG}.silver.dim_partners").select(
        "partner_code", "partner_name", "category", "partner_tier"
    )
    quarantine = spark.read.table(f"{CATALOG}.ops.quarantine_records")

    b_agg = bookings.groupBy("batch_date", "partner_code").agg(
        F.count("*").alias("expected_settle_bookings"),
        F.round(F.sum(F.col("fare_usd") + F.col("tax_usd")), 2).alias("expected_gross_usd"),
    )

    s_agg = settlements.groupBy("batch_date", "partner_code").agg(
        F.count("*").alias("settled_bookings"),
        F.round(F.sum("gross_amount_usd"), 2).alias("settled_gross_usd"),
        F.round(F.sum("commission_usd"), 2).alias("settled_commission_usd"),
        F.round(F.sum("net_payable_usd"), 2).alias("settled_net_payable_usd"),
    )

    q_agg = quarantine.groupBy("batch_date", "partner_code").agg(
        F.count("*").alias("quarantined_records"),
        F.round(F.sum("amount_usd_at_risk"), 2).alias("revenue_at_risk_usd"),
    )

    return (
        b_agg.join(s_agg, on=["batch_date", "partner_code"], how="full_outer")
        .join(q_agg, on=["batch_date", "partner_code"], how="left")
        .join(partners, on="partner_code", how="left")
        .withColumn("expected_settle_bookings", F.coalesce(F.col("expected_settle_bookings"), F.lit(0)))
        .withColumn("settled_bookings", F.coalesce(F.col("settled_bookings"), F.lit(0)))
        .withColumn("expected_gross_usd", F.coalesce(F.col("expected_gross_usd"), F.lit(0.0)))
        .withColumn("settled_gross_usd", F.coalesce(F.col("settled_gross_usd"), F.lit(0.0)))
        .withColumn("settled_commission_usd", F.coalesce(F.col("settled_commission_usd"), F.lit(0.0)))
        .withColumn("settled_net_payable_usd", F.coalesce(F.col("settled_net_payable_usd"), F.lit(0.0)))
        .withColumn("quarantined_records", F.coalesce(F.col("quarantined_records"), F.lit(0)))
        .withColumn("revenue_at_risk_usd", F.coalesce(F.col("revenue_at_risk_usd"), F.lit(0.0)))
        .withColumn(
            "unmatched_bookings",
            F.greatest(F.lit(0), F.col("expected_settle_bookings") - F.col("settled_bookings")),
        )
        .withColumn(
            "settlement_match_rate_pct",
            F.round(
                (F.col("settled_bookings") * 100.0) / F.greatest(F.col("expected_settle_bookings"), F.lit(1)),
                2,
            ),
        )
        .withColumn(
            "gross_variance_usd",
            F.round(F.col("expected_gross_usd") - F.col("settled_gross_usd"), 2),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )

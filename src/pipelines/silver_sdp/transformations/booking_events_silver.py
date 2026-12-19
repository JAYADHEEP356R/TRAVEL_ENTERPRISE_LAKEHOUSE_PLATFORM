"""Silver validation, quarantine split, and Auto CDC dedup for Travel booking_events."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("de057.catalog", "jayadheep_r")

BOOKING_EXPECTATIONS = {
    "no_rescued_schema_drift": "_rescued_data IS NULL AND schema_version = 'v1.0'",
    "required_event_id": "event_id IS NOT NULL",
    "required_booking_id": "booking_id IS NOT NULL",
    "required_customer_id": "customer_id IS NOT NULL",
    "valid_partner_fk": "_known_partner = true",
    "valid_fare_bounds": "fare_usd IS NOT NULL AND fare_usd > 0.0 AND fare_usd <= 25000.0",
    "valid_tax_amount": "tax_usd IS NOT NULL AND tax_usd >= 0.0",
    "valid_channel": "channel IN ('MOBILE', 'WEB', 'AGENCY', 'CORPORATE')",
    "valid_product_type": "product_type IN ('FLIGHT', 'HOTEL', 'PACKAGE', 'CAR')",
    "valid_route_and_ts": "origin_code IS NOT NULL AND destination_code IS NOT NULL AND origin_code <> destination_code AND event_ts_parsed IS NOT NULL",
}


@dp.temporary_view(
    name="v_booking_events_validated",
    comment="Evaluates 10 explicit DQ rules on Bronze booking_events without silent drops.",
)
@dp.expect_all(BOOKING_EXPECTATIONS)
def v_booking_events_validated():
    partners = spark.read.table(f"{CATALOG}.bronze.dim_partners_raw").select(
        "partner_code", F.lit(True).alias("_known_partner")
    )

    base = (
        spark.readStream.table(f"{CATALOG}.bronze.booking_events_raw")
        .join(partners, on="partner_code", how="left")
        .withColumn("_known_partner", F.coalesce(F.col("_known_partner"), F.lit(False)))
        .withColumn("event_ts_parsed", F.to_timestamp("event_ts"))
        .withColumn("departure_date_parsed", F.to_date("departure_date"))
        .withColumn("batch_date_parsed", F.to_date("batch_date"))
        .withColumn(
            "_is_late_arrival",
            F.when(
                F.col("event_ts_parsed").isNotNull() & F.col("batch_date_parsed").isNotNull(),
                F.datediff(F.col("batch_date_parsed"), F.to_date("event_ts_parsed")) >= 1,
            ).otherwise(F.lit(False)),
        )
    )

    error_checks = [
        F.when(
            F.col("_rescued_data").isNotNull() | (F.coalesce(F.col("schema_version"), F.lit("")) != "v1.0"),
            F.lit("SCHEMA_DRIFT_OR_RESCUED"),
        ),
        F.when(F.col("event_id").isNull(), F.lit("NULL_EVENT_ID")),
        F.when(F.col("booking_id").isNull(), F.lit("NULL_BOOKING_ID")),
        F.when(F.col("customer_id").isNull(), F.lit("NULL_CUSTOMER_ID")),
        F.when(~F.col("_known_partner"), F.lit("UNKNOWN_PARTNER_CODE")),
        F.when(
            F.col("fare_usd").isNull() | (F.col("fare_usd") <= 0.0) | (F.col("fare_usd") > 25000.0),
            F.lit("INVALID_FARE_AMOUNT"),
        ),
        F.when(F.col("tax_usd").isNull() | (F.col("tax_usd") < 0.0), F.lit("INVALID_TAX_AMOUNT")),
        F.when(~F.col("channel").isin("MOBILE", "WEB", "AGENCY", "CORPORATE"), F.lit("INVALID_CHANNEL")),
        F.when(~F.col("product_type").isin("FLIGHT", "HOTEL", "PACKAGE", "CAR"), F.lit("INVALID_PRODUCT_TYPE")),
        F.when(
            F.col("origin_code").isNull()
            | F.col("destination_code").isNull()
            | (F.col("origin_code") == F.col("destination_code"))
            | F.col("event_ts_parsed").isNull(),
            F.lit("INVALID_ROUTE_OR_TIMESTAMP"),
        ),
    ]

    return base.withColumn("_dq_errors", F.array_compact(F.array(*error_checks))).withColumn(
        "_is_valid", F.size(F.col("_dq_errors")) == 0
    )


@dp.temporary_view(
    name="v_booking_events_valid",
    comment="Valid booking events routed to Silver Auto CDC deduplication.",
)
def v_booking_events_valid():
    return (
        spark.readStream.table("v_booking_events_validated")
        .filter(F.col("_is_valid"))
        .withColumn("_cdc_seq", F.struct(F.col("event_ts_parsed"), F.col("_ingested_at")))
    )


dp.create_streaming_table(
    name=f"{CATALOG}.silver.booking_events_clean",
    comment="Deduplicated, DQ-validated Travel booking events (SCD Type 1 via Auto CDC, full Bronze traceability).",
    cluster_by=["batch_date", "partner_code"],
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target=f"{CATALOG}.silver.booking_events_clean",
    source="v_booking_events_valid",
    keys=["booking_id"],
    sequence_by="_cdc_seq",
    except_column_list=[
        "_dq_errors",
        "_is_valid",
        "_known_partner",
        "_rescued_data",
        "_cdc_seq",
    ],
    stored_as_scd_type=1,
)

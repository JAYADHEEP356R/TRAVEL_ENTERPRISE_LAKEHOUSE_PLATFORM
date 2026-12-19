"""Silver validation, freshness calculation, quarantine split, and Auto CDC dedup for partner_settlements."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("de057.catalog", "jayadheep_r")

SETTLEMENT_EXPECTATIONS = {
    "no_rescued_data": "_rescued_data IS NULL",
    "required_settlement_id": "settlement_id IS NOT NULL",
    "required_booking_id": "booking_id IS NOT NULL",
    "valid_partner_fk": "_known_partner = true",
    "positive_gross_amount": "gross_amount_usd IS NOT NULL AND gross_amount_usd > 0.0 AND gross_amount_usd <= 25000.0",
    "positive_net_payable": "net_payable_usd IS NOT NULL AND net_payable_usd > 0.0",
    "valid_commission_bounds": "commission_usd IS NOT NULL AND commission_usd >= 0.0 AND commission_usd < gross_amount_usd",
    "arithmetic_reconciliation": "ABS((gross_amount_usd - commission_usd) - net_payable_usd) <= 0.05",
    "valid_status_and_ts": "settlement_status IN ('SETTLED', 'PENDING', 'DISPUTED') AND batch_ts_parsed IS NOT NULL",
}


@dp.temporary_view(
    name="v_partner_settlements_validated",
    comment="Evaluates 9 DQ rules + freshness SLA lag on Bronze partner_settlements without silent drops.",
)
@dp.expect_all(SETTLEMENT_EXPECTATIONS)
def v_partner_settlements_validated():
    partners = spark.read.table(f"{CATALOG}.bronze.dim_partners_raw").select(
        "partner_code", F.lit(True).alias("_known_partner")
    )

    base = (
        spark.readStream.table(f"{CATALOG}.bronze.partner_settlements_raw")
        .join(partners, on="partner_code", how="left")
        .withColumn("_known_partner", F.coalesce(F.col("_known_partner"), F.lit(False)))
        .withColumn("batch_ts_parsed", F.to_timestamp("batch_ts"))
        .withColumn("invoice_date_parsed", F.to_date("invoice_date"))
        .withColumn("batch_date_parsed", F.to_date("batch_date"))
        .withColumn(
            "_sla_anchor_ts",
            F.to_timestamp(F.concat(F.col("batch_date"), F.lit("T10:00:00Z"))),
        )
        .withColumn(
            "_freshness_lag_min",
            F.when(
                F.col("batch_ts_parsed").isNotNull() & F.col("_sla_anchor_ts").isNotNull(),
                (F.unix_timestamp("batch_ts_parsed") - F.unix_timestamp("_sla_anchor_ts")) / 60.0,
            ).otherwise(F.lit(None).cast("double")),
        )
    )

    error_checks = [
        F.when(F.col("_rescued_data").isNotNull(), F.lit("SCHEMA_DRIFT_OR_RESCUED")),
        F.when(F.col("settlement_id").isNull(), F.lit("NULL_SETTLEMENT_ID")),
        F.when(F.col("booking_id").isNull(), F.lit("NULL_BOOKING_ID")),
        F.when(~F.col("_known_partner"), F.lit("UNKNOWN_PARTNER_CODE")),
        F.when(
            F.col("gross_amount_usd").isNull()
            | (F.col("gross_amount_usd") <= 0.0)
            | (F.col("gross_amount_usd") > 25000.0),
            F.lit("INVALID_GROSS_AMOUNT"),
        ),
        F.when(
            F.col("net_payable_usd").isNull() | (F.col("net_payable_usd") <= 0.0),
            F.lit("NEGATIVE_OR_ZERO_NET_PAYABLE"),
        ),
        F.when(
            F.col("commission_usd").isNull()
            | (F.col("commission_usd") < 0.0)
            | (F.col("commission_usd") >= F.col("gross_amount_usd")),
            F.lit("INVALID_COMMISSION"),
        ),
        F.when(
            F.abs((F.col("gross_amount_usd") - F.col("commission_usd")) - F.col("net_payable_usd")) > 0.05,
            F.lit("ARITHMETIC_MISMATCH"),
        ),
        F.when(
            ~F.col("settlement_status").isin("SETTLED", "PENDING", "DISPUTED") | F.col("batch_ts_parsed").isNull(),
            F.lit("INVALID_STATUS_OR_TIMESTAMP"),
        ),
    ]

    return base.withColumn("_dq_errors", F.array_compact(F.array(*error_checks))).withColumn(
        "_is_valid", F.size(F.col("_dq_errors")) == 0
    )


@dp.temporary_view(
    name="v_partner_settlements_valid",
    comment="Valid partner settlements routed to Silver Auto CDC deduplication.",
)
def v_partner_settlements_valid():
    return (
        spark.readStream.table("v_partner_settlements_validated")
        .filter(F.col("_is_valid"))
        .withColumn("_cdc_seq", F.struct(F.col("batch_ts_parsed"), F.col("_ingested_at")))
    )


dp.create_streaming_table(
    name=f"{CATALOG}.silver.partner_settlements_clean",
    comment="Deduplicated, DQ-validated Travel partner settlements (SCD Type 1 via Auto CDC, full Bronze traceability).",
    cluster_by=["batch_date", "partner_code"],
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target=f"{CATALOG}.silver.partner_settlements_clean",
    source="v_partner_settlements_valid",
    keys=["settlement_id"],
    sequence_by="_cdc_seq",
    except_column_list=[
        "_dq_errors",
        "_is_valid",
        "_known_partner",
        "_rescued_data",
        "_sla_anchor_ts",
        "_cdc_seq",
    ],
    stored_as_scd_type=1,
)

"""Zero-loss Quarantine table (Append Flows) and metadata-driven Batch DQ Metrics MV."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("de057.catalog", "jayadheep_r")

dp.create_streaming_table(
    name=f"{CATALOG}.ops.quarantine_records",
    comment="Zero-loss quarantine holding every rejected or schema-drifted record with full payload and reason codes.",
    cluster_by=["batch_date", "feed_name"],
    table_properties={"quality": "ops"},
)


@dp.append_flow(
    target=f"{CATALOG}.ops.quarantine_records",
    name="quarantine_booking_events_flow",
)
def quarantine_booking_events_flow():
    return (
        spark.readStream.table("v_booking_events_validated")
        .filter(~F.col("_is_valid"))
        .select(
            F.lit("booking_events").alias("feed_name"),
            F.col("batch_date"),
            F.coalesce(F.col("booking_id"), F.col("event_id"), F.lit("UNKNOWN")).alias("record_key"),
            F.col("partner_code"),
            F.element_at(F.col("_dq_errors"), 1).alias("primary_rule_failed"),
            F.col("_dq_errors").alias("dq_errors"),
            F.col("_rescued_data").alias("rescued_data"),
            F.coalesce(F.col("fare_usd"), F.lit(0.0)).cast("double").alias("amount_usd_at_risk"),
            F.to_json(
                F.struct(
                    "event_id",
                    "booking_id",
                    "customer_id",
                    "channel",
                    "product_type",
                    "partner_code",
                    "fare_usd",
                    "tax_usd",
                    "event_ts",
                    "schema_version",
                )
            ).alias("raw_payload"),
            F.col("_source_file"),
            F.col("_record_hash"),
            F.current_timestamp().alias("quarantined_at"),
            F.lit("OPEN").alias("quarantine_status"),
        )
    )


@dp.append_flow(
    target=f"{CATALOG}.ops.quarantine_records",
    name="quarantine_partner_settlements_flow",
)
def quarantine_partner_settlements_flow():
    return (
        spark.readStream.table("v_partner_settlements_validated")
        .filter(~F.col("_is_valid"))
        .select(
            F.lit("partner_settlements").alias("feed_name"),
            F.col("batch_date"),
            F.coalesce(F.col("settlement_id"), F.col("booking_id"), F.lit("UNKNOWN")).alias("record_key"),
            F.col("partner_code"),
            F.element_at(F.col("_dq_errors"), 1).alias("primary_rule_failed"),
            F.col("_dq_errors").alias("dq_errors"),
            F.col("_rescued_data").alias("rescued_data"),
            F.abs(F.coalesce(F.col("gross_amount_usd"), F.lit(0.0))).cast("double").alias("amount_usd_at_risk"),
            F.to_json(
                F.struct(
                    "settlement_id",
                    "booking_id",
                    "partner_code",
                    "gross_amount_usd",
                    "commission_usd",
                    "net_payable_usd",
                    "settlement_status",
                    "batch_ts",
                )
            ).alias("raw_payload"),
            F.col("_source_file"),
            F.col("_record_hash"),
            F.current_timestamp().alias("quarantined_at"),
            F.lit("OPEN").alias("quarantine_status"),
        )
    )


@dp.materialized_view(
    name=f"{CATALOG}.ops.batch_dq_metrics",
    comment="Per-batch, per-feed DQ, deduplication, distribution, and freshness SLA metrics evaluated against ops.pipeline_config.",
    cluster_by=["batch_date", "feed_name"],
)
def batch_dq_metrics():
    cfg = spark.read.table(f"{CATALOG}.ops.pipeline_config")
    quar_agg = (
        spark.read.table(f"{CATALOG}.ops.quarantine_records")
        .groupBy("batch_date", "feed_name")
        .agg(
            F.count("*").alias("quarantined_row_count"),
            F.sum("amount_usd_at_risk").alias("quarantined_amount_usd"),
        )
    )

    # Feed 1: booking_events
    b_raw = (
        spark.read.table(f"{CATALOG}.bronze.booking_events_raw")
        .withColumn("event_ts_parsed", F.to_timestamp("event_ts"))
        .withColumn("batch_date_parsed", F.to_date("batch_date"))
        .withColumn(
            "_sla_anchor_ts",
            F.to_timestamp(F.concat(F.col("batch_date"), F.lit("T10:00:00Z"))),
        )
        .groupBy("batch_date")
        .agg(
            F.count("*").alias("raw_row_count"),
            F.countDistinct("booking_id").alias("distinct_key_count"),
            F.sum(
                F.when(F.col("customer_id").isNull() | F.col("fare_usd").isNull(), 1).otherwise(0)
            ).alias("null_critical_count"),
            F.sum(F.when(F.col("_rescued_data").isNotNull() | (F.col("schema_version") != "v1.0"), 1).otherwise(0)).alias(
                "rescued_schema_drift_count"
            ),
            F.sum(
                F.when(
                    F.datediff(F.col("batch_date_parsed"), F.to_date("event_ts_parsed")) >= 1,
                    1,
                ).otherwise(0)
            ).alias("late_arrival_count"),
            F.avg("fare_usd").alias("avg_amount_usd"),
            F.stddev("fare_usd").alias("std_amount_usd"),
            F.max(
                (F.unix_timestamp("event_ts_parsed") - F.unix_timestamp("_sla_anchor_ts")) / 60.0
            ).alias("max_freshness_lag_min"),
        )
        .withColumn("feed_name", F.lit("booking_events"))
    )
    b_clean = (
        spark.read.table(f"{CATALOG}.silver.booking_events_clean")
        .groupBy("batch_date")
        .agg(F.count("*").alias("clean_row_count"))
        .withColumn("feed_name", F.lit("booking_events"))
    )

    # Feed 2: partner_settlements
    s_raw = (
        spark.read.table(f"{CATALOG}.bronze.partner_settlements_raw")
        .withColumn("batch_ts_parsed", F.to_timestamp("batch_ts"))
        .withColumn(
            "_sla_anchor_ts",
            F.to_timestamp(F.concat(F.col("batch_date"), F.lit("T10:00:00Z"))),
        )
        .groupBy("batch_date")
        .agg(
            F.count("*").alias("raw_row_count"),
            F.countDistinct("settlement_id").alias("distinct_key_count"),
            F.sum(
                F.when(F.col("settlement_id").isNull() | F.col("gross_amount_usd").isNull(), 1).otherwise(0)
            ).alias("null_critical_count"),
            F.sum(F.when(F.col("_rescued_data").isNotNull(), 1).otherwise(0)).alias("rescued_schema_drift_count"),
            F.lit(0).cast("long").alias("late_arrival_count"),
            F.avg("gross_amount_usd").alias("avg_amount_usd"),
            F.stddev("gross_amount_usd").alias("std_amount_usd"),
            F.max(
                (F.unix_timestamp("batch_ts_parsed") - F.unix_timestamp("_sla_anchor_ts")) / 60.0
            ).alias("max_freshness_lag_min"),
        )
        .withColumn("feed_name", F.lit("partner_settlements"))
    )
    s_clean = (
        spark.read.table(f"{CATALOG}.silver.partner_settlements_clean")
        .groupBy("batch_date")
        .agg(F.count("*").alias("clean_row_count"))
        .withColumn("feed_name", F.lit("partner_settlements"))
    )

    raw_union = b_raw.unionByName(s_raw)
    clean_union = b_clean.unionByName(s_clean)

    joined = (
        raw_union.join(clean_union, on=["batch_date", "feed_name"], how="left")
        .join(quar_agg, on=["batch_date", "feed_name"], how="left")
        .join(cfg, on="feed_name", how="left")
        .withColumn("clean_row_count", F.coalesce(F.col("clean_row_count"), F.lit(0)))
        .withColumn("quarantined_row_count", F.coalesce(F.col("quarantined_row_count"), F.lit(0)))
        .withColumn("quarantined_amount_usd", F.round(F.coalesce(F.col("quarantined_amount_usd"), F.lit(0.0)), 2))
        .withColumn("duplicate_row_count", F.greatest(F.lit(0), F.col("raw_row_count") - F.col("distinct_key_count")))
        .withColumn(
            "duplicate_rate_pct",
            F.round((F.col("duplicate_row_count") * 100.0) / F.greatest(F.col("raw_row_count"), F.lit(1)), 2),
        )
        .withColumn(
            "null_rate_pct",
            F.round((F.col("null_critical_count") * 100.0) / F.greatest(F.col("raw_row_count"), F.lit(1)), 2),
        )
        .withColumn(
            "dq_pass_rate_pct",
            F.round(
                ((F.col("raw_row_count") - F.col("quarantined_row_count")) * 100.0)
                / F.greatest(F.col("raw_row_count"), F.lit(1)),
                2,
            ),
        )
        .withColumn("max_freshness_lag_min", F.round(F.coalesce(F.col("max_freshness_lag_min"), F.lit(0.0)), 1))
        .withColumn(
            "freshness_breach_flag",
            F.col("max_freshness_lag_min") > F.coalesce(F.col("freshness_sla_minutes"), F.lit(60)),
        )
        .withColumn("avg_amount_usd", F.round(F.coalesce(F.col("avg_amount_usd"), F.lit(0.0)), 2))
        .withColumn("std_amount_usd", F.round(F.coalesce(F.col("std_amount_usd"), F.lit(0.0)), 2))
        .withColumn(
            "dq_status",
            F.when(
                (F.col("null_rate_pct") > F.col("max_null_rate_pct"))
                | (F.col("duplicate_rate_pct") > F.col("max_duplicate_rate_pct"))
                | (F.col("rescued_schema_drift_count") > 0)
                | F.col("freshness_breach_flag"),
                F.lit("FAIL"),
            )
            .when(F.col("quarantined_row_count") > 0, F.lit("WARN"))
            .otherwise(F.lit("PASS")),
        )
        .withColumn("_computed_at", F.current_timestamp())
    )

    return joined.select(
        "batch_date",
        "feed_name",
        "raw_row_count",
        "clean_row_count",
        "quarantined_row_count",
        "quarantined_amount_usd",
        "duplicate_row_count",
        "duplicate_rate_pct",
        "null_critical_count",
        "null_rate_pct",
        "rescued_schema_drift_count",
        "late_arrival_count",
        "avg_amount_usd",
        "std_amount_usd",
        "max_freshness_lag_min",
        "freshness_sla_minutes",
        "freshness_breach_flag",
        "dq_pass_rate_pct",
        "dq_status",
        "owner_team",
        "downstream_gold_tables",
        "_computed_at",
    )

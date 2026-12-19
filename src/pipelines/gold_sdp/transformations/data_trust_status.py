"""Gold Materialized View: Dataset Trust Badge (TRUSTED / DEGRADED / HOLD) for Business Consumers."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("de057.catalog", "jayadheep_r")


@dp.materialized_view(
    name="data_trust_status",
    comment="Business-facing reliability badge per batch and feed summarizing DQ pass rate, freshness, and exposure.",
    cluster_by=["batch_date", "feed_name"],
    table_properties={"quality": "gold"},
)
def data_trust_status():
    dq = spark.read.table(f"{CATALOG}.ops.batch_dq_metrics")

    return (
        dq.withColumn(
            "trust_status",
            F.when(
                (F.col("dq_status") == "FAIL")
                | F.col("freshness_breach_flag")
                | (F.col("rescued_schema_drift_count") > 0)
                | (F.col("dq_pass_rate_pct") < 95.0),
                F.lit("HOLD"),
            )
            .when((F.col("dq_status") == "WARN") | (F.col("quarantined_row_count") > 0), F.lit("DEGRADED"))
            .otherwise(F.lit("TRUSTED")),
        )
        .withColumn(
            "trust_reason",
            F.when(
                F.col("trust_status") == "TRUSTED",
                F.lit("All schema, completeness, uniqueness, and freshness SLAs passed."),
            ).otherwise(
                F.concat_ws(
                    " | ",
                    F.when(
                        F.col("rescued_schema_drift_count") > 0,
                        F.concat(F.lit("Schema drift rows: "), F.col("rescued_schema_drift_count")),
                    ),
                    F.when(
                        F.col("freshness_breach_flag"),
                        F.concat(F.lit("Freshness SLA breach (lag "), F.col("max_freshness_lag_min"), F.lit("m)")),
                    ),
                    F.when(
                        F.col("quarantined_row_count") > 0,
                        F.concat(
                            F.lit("Quarantined rows: "),
                            F.col("quarantined_row_count"),
                            F.lit(" ($"),
                            F.col("quarantined_amount_usd"),
                            F.lit(" at risk)"),
                        ),
                    ),
                    F.when(
                        F.col("duplicate_rate_pct") > 1.5,
                        F.concat(F.lit("Duplicate rate: "), F.col("duplicate_rate_pct"), F.lit("%")),
                    ),
                )
            ),
        )
        .select(
            "batch_date",
            "feed_name",
            "trust_status",
            "trust_reason",
            "dq_status",
            "dq_pass_rate_pct",
            "raw_row_count",
            "clean_row_count",
            "quarantined_row_count",
            "quarantined_amount_usd",
            "duplicate_row_count",
            "rescued_schema_drift_count",
            "max_freshness_lag_min",
            "owner_team",
            "downstream_gold_tables",
            "_computed_at",
        )
    )

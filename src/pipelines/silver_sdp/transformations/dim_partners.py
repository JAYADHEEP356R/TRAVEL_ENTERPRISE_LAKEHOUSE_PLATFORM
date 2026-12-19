"""Silver partner dimension Materialized View."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("de057.catalog", "jayadheep_r")


@dp.materialized_view(
    name=f"{CATALOG}.silver.dim_partners",
    comment="Validated Travel partner master dimension used for referential integrity and BI slicing.",
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_fail(
    {
        "partner_code_not_null": "partner_code IS NOT NULL",
        "valid_commission_rate": "default_commission_rate >= 0.0 AND default_commission_rate < 0.5",
        "valid_sla_minutes": "sla_minutes > 0",
    }
)
def dim_partners():
    return (
        spark.read.table(f"{CATALOG}.bronze.dim_partners_raw")
        .dropDuplicates(["partner_code"])
        .withColumn("_silver_updated_at", F.current_timestamp())
    )

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Bronze source location from pipeline configuration (bronze_catalog / bronze_schema).
BRONZE = f"{spark.conf.get('bronze_catalog')}.{spark.conf.get('bronze_schema')}"

# Silver products: full history (SCD Type 2) per product_id, sequenced by updated_at.
# Rate changes arrive as new rows; each version gets __START_AT / __END_AT validity
# columns (current version: __END_AT IS NULL).


@dp.temporary_view(name="products_clean_v")
@dp.expect_all_or_drop({
    "product_id_not_null": "product_id IS NOT NULL",
    "product_name_not_null": "product_name IS NOT NULL",
    "updated_at_not_null": "updated_at IS NOT NULL",
})
@dp.expect_all({
    "valid_interest_rate": "interest_rate BETWEEN 0 AND 100",
    "non_negative_min_balance": "min_balance IS NULL OR min_balance >= 0",
    "valid_status": "status IN ('ACTIVE', 'INACTIVE', 'DISCONTINUED')",
    "no_rescued_data": "_rescued_data IS NULL",
})
def products_clean_v():
    return (
        spark.readStream.option("skipChangeCommits", "true")
        .table(f"{BRONZE}.products")
        .select(
            F.upper(F.trim("product_id")).alias("product_id"),
            F.trim("product_name").alias("product_name"),
            F.upper(F.trim("product_type")).alias("product_type"),
            F.upper(F.trim("product_category")).alias("product_category"),
            F.upper(F.trim("currency")).alias("currency"),
            "interest_rate",
            "min_balance",
            "launch_date",
            F.upper(F.trim("status")).alias("status"),
            "updated_at",
            "ingested_at",
            "source_file",
            "_rescued_data",
        )
    )


dp.create_streaming_table(
    name="products",
    comment="Silver products - SCD Type 2 history per product_id (rate changes tracked via __START_AT/__END_AT).",
)

dp.create_auto_cdc_flow(
    target="products",
    source="products_clean_v",
    keys=["product_id"],
    sequence_by="updated_at",
    except_column_list=["_rescued_data"],
    stored_as_scd_type=2,
    # Only business attributes open a new version; audit-column changes do not.
    track_history_except_column_list=["ingested_at", "source_file", "updated_at"],
)

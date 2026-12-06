from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE = f"{spark.conf.get('bronze_catalog', 'dev_bronze')}.{spark.conf.get('bronze_schema', 'banking')}"


@dp.temporary_view(name="products_clean", comment="Trimmed and typed product changes from bronze.")
@dp.expect_all_or_drop({
    "product_id_not_null": "product_id IS NOT NULL",
    "updated_at_not_null": "updated_at IS NOT NULL",
    "product_name_not_null": "product_name IS NOT NULL",
    "valid_interest_rate": "interest_rate BETWEEN 0 AND 100",
})
@dp.expect_all({
    "non_negative_min_balance": "min_balance >= 0",
    "launch_date_not_null": "launch_date IS NOT NULL",
})
def products_clean():
    return spark.readStream.table(f"{BRONZE}.products").select(
        F.expr("trim(product_id)").alias("product_id"),
        F.expr("trim(product_name)").alias("product_name"),
        F.expr("upper(trim(product_category))").alias("product_category"),
        F.expr("upper(trim(product_type))").alias("product_type"),
        F.expr("try_cast(trim(interest_rate) AS DECIMAL(5, 2))").alias("interest_rate"),
        F.expr("try_cast(trim(min_balance) AS DECIMAL(18, 2))").alias("min_balance"),
        F.expr("upper(trim(currency))").alias("currency"),
        F.expr("upper(trim(status))").alias("status"),
        F.expr("try_cast(trim(launch_date) AS DATE)").alias("launch_date"),
        F.expr("try_cast(trim(updated_at) AS TIMESTAMP)").alias("updated_at"),
        "_source_file",
        "_ingested_at",
    )


dp.create_streaming_table(
    name="products",
    comment="Product history incl. interest rate changes (SCD Type 2 on updated_at). Current rows have __END_AT IS NULL.",
)

dp.create_auto_cdc_flow(
    target="products",
    source="products_clean",
    keys=["product_id"],
    sequence_by="updated_at",
    stored_as_scd_type=2,
    track_history_except_column_list=["_source_file", "_ingested_at"],
)

from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path", "/Volumes/data/landing/banking")


@dp.table(
    name="accounts",
    comment="Raw account files from the landing volume, all columns kept as strings.",
)
@dp.expect_or_drop("account_id_not_null", "account_id IS NOT NULL")
@dp.expect_all({
    "customer_id_not_null": "customer_id IS NOT NULL",
    "product_id_not_null": "product_id IS NOT NULL",
    "branch_id_not_null": "branch_id IS NOT NULL",
    "valid_status": "status IN ('ACTIVE', 'DORMANT', 'CLOSED')",
    "valid_currency": "currency IN ('NPR', 'USD')",
    "balance_is_numeric": "try_cast(current_balance AS DOUBLE) IS NOT NULL",
    "open_date_is_date": "try_cast(open_date AS DATE) IS NOT NULL",
    "no_rescued_data": "_rescued_data IS NULL",
})
def accounts():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{LANDING_PATH}/accounts/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

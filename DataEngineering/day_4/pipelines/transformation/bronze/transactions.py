from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path", "/Volumes/data/landing/banking")


@dp.table(
    name="transactions",
    comment="Raw transactions exactly as received (duplicates, late and bad rows included), all columns kept as strings.",
)
@dp.expect_or_drop("txn_id_not_null", "txn_id IS NOT NULL")
@dp.expect_all({
    "account_id_not_null": "account_id IS NOT NULL",
    "txn_ts_is_timestamp": "try_cast(txn_ts AS TIMESTAMP) IS NOT NULL",
    "amount_is_numeric": "try_cast(amount AS DOUBLE) IS NOT NULL",
    "positive_amount": "try_cast(amount AS DOUBLE) > 0",
    "valid_dr_cr": "dr_cr IN ('DR', 'CR')",
    "valid_currency": "currency IN ('NPR', 'USD')",
    "standard_status": "status IN ('SUCCESS', 'FAILED')",
    "no_rescued_data": "_rescued_data IS NULL",
})
def transactions():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{LANDING_PATH}/transactions/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

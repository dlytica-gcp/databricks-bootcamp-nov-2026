from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path", "/Volumes/data/landing/banking")


@dp.table(
    name="loans",
    comment="Raw loan files (new loans and balance/status updates), all columns kept as strings.",
)
@dp.expect_or_drop("loan_id_not_null", "loan_id IS NOT NULL")
@dp.expect_all({
    "customer_id_not_null": "customer_id IS NOT NULL",
    "positive_sanctioned_amount": "try_cast(sanctioned_amount AS DOUBLE) > 0",
    "valid_interest_rate": "try_cast(interest_rate AS DOUBLE) BETWEEN 0 AND 100",
    "positive_tenure": "try_cast(tenure_months AS INT) > 0",
    "maturity_after_disbursement": "try_cast(maturity_date AS DATE) >= try_cast(disbursement_date AS DATE)",
    "valid_status": "status IN ('ACTIVE', 'OVERDUE', 'CLOSED')",
    "no_rescued_data": "_rescued_data IS NULL",
})
def loans():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{LANDING_PATH}/loans/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path", "/Volumes/data/landing/banking")


@dp.table(
    name="loan_repayments",
    comment="Raw loan installments (EMI schedule and payments), all columns kept as strings.",
)
@dp.expect_or_drop("repayment_id_not_null", "repayment_id IS NOT NULL")
@dp.expect_all({
    "loan_id_not_null": "loan_id IS NOT NULL",
    "positive_installment_no": "try_cast(installment_no AS INT) > 0",
    "due_date_is_date": "try_cast(due_date AS DATE) IS NOT NULL",
    "non_negative_emi": "try_cast(emi_amount AS DOUBLE) >= 0",
    "valid_status": "status IN ('PAID', 'LATE', 'PARTIAL', 'MISSED')",
    "no_rescued_data": "_rescued_data IS NULL",
})
def loan_repayments():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{LANDING_PATH}/loan_repayments/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

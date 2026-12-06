from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path", "/Volumes/data/landing/banking")


@dp.table(
    name="customers",
    comment="Raw customer files (new customers and changes), all columns kept as strings.",
)
@dp.expect_or_drop("customer_id_not_null", "customer_id IS NOT NULL")
@dp.expect_all({
    "full_name_not_null": "full_name IS NOT NULL",
    "valid_customer_type": "customer_type IN ('INDIVIDUAL', 'BUSINESS')",
    "valid_kyc_status": "kyc_status IN ('Verified', 'Pending', 'Expired')",
    "valid_email": "email IS NULL OR email LIKE '%_@_%._%'",
    "date_of_birth_is_date": "try_cast(date_of_birth AS DATE) IS NOT NULL",
    "onboarding_date_is_date": "try_cast(onboarding_date AS DATE) IS NOT NULL",
    "updated_at_is_timestamp": "try_cast(updated_at AS TIMESTAMP) IS NOT NULL",
    "no_rescued_data": "_rescued_data IS NULL",
})
def customers():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{LANDING_PATH}/customers/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path", "/Volumes/data/landing/banking")


@dp.table(
    name="products",
    comment="Raw product list (rate changes arrive as new rows), all columns kept as strings.",
)
@dp.expect_or_drop("product_id_not_null", "product_id IS NOT NULL")
@dp.expect_all({
    "product_name_not_null": "product_name IS NOT NULL",
    "valid_interest_rate": "try_cast(interest_rate AS DOUBLE) BETWEEN 0 AND 100",
    "non_negative_min_balance": "try_cast(min_balance AS DOUBLE) >= 0",
    "updated_at_is_timestamp": "try_cast(updated_at AS TIMESTAMP) IS NOT NULL",
    "no_rescued_data": "_rescued_data IS NULL",
})
def products():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{LANDING_PATH}/products/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

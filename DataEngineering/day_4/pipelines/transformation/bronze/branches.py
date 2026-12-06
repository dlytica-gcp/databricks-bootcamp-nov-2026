from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path", "/Volumes/data/landing/banking")


@dp.table(
    name="branches",
    comment="Raw branch list from the landing volume, all columns kept as strings.",
)
@dp.expect_or_drop("branch_id_not_null", "branch_id IS NOT NULL")
@dp.expect_all({
    "branch_name_not_null": "branch_name IS NOT NULL",
    "opened_date_is_date": "try_cast(opened_date AS DATE) IS NOT NULL",
    "updated_at_is_timestamp": "try_cast(updated_at AS TIMESTAMP) IS NOT NULL",
    "no_rescued_data": "_rescued_data IS NULL",
})
def branches():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{LANDING_PATH}/branches/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

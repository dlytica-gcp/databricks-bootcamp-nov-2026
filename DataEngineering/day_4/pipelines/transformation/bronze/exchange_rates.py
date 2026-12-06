from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path", "/Volumes/data/landing/banking")


@dp.table(
    name="exchange_rates",
    comment="Raw daily exchange rates (unit varies: INR per 100, JPY per 10), all columns kept as strings.",
)
@dp.expect_all_or_drop({
    "rate_date_not_null": "rate_date IS NOT NULL",
    "currency_code_not_null": "currency_code IS NOT NULL",
})
@dp.expect_all({
    "rate_date_is_date": "try_cast(rate_date AS DATE) IS NOT NULL",
    "positive_unit": "try_cast(unit AS INT) > 0",
    "positive_buy_rate": "try_cast(buy_rate AS DOUBLE) > 0",
    "sell_not_below_buy": "try_cast(sell_rate AS DOUBLE) >= try_cast(buy_rate AS DOUBLE)",
    "no_rescued_data": "_rescued_data IS NULL",
})
def exchange_rates():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{LANDING_PATH}/exchange_rates/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

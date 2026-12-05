from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Bronze source location from pipeline configuration (bronze_catalog / bronze_schema).
BRONZE = f"{spark.conf.get('bronze_catalog')}.{spark.conf.get('bronze_schema')}"

# Silver exchange rates: one row per (currency_code, rate_date).
# Rates are quoted per `unit` (e.g. INR per 100, JPY per 10); *_per_unit columns
# normalize them to NPR per 1 unit of foreign currency. Re-sent rates for the same
# day are deduplicated, keeping the most recently ingested value.


@dp.temporary_view(name="exchange_rates_clean_v")
@dp.expect_all_or_drop({
    "currency_code_not_null": "currency_code IS NOT NULL",
    "rate_date_not_null": "rate_date IS NOT NULL",
    "positive_unit": "unit IS NOT NULL AND unit > 0",
    "positive_buy_rate": "buy_rate IS NOT NULL AND buy_rate > 0",
    "positive_sell_rate": "sell_rate IS NOT NULL AND sell_rate > 0",
})
@dp.expect_all({
    "sell_gte_buy": "sell_rate >= buy_rate",
    "no_rescued_data": "_rescued_data IS NULL",
})
def exchange_rates_clean_v():
    return (
        spark.readStream.option("skipChangeCommits", "true")
        .table(f"{BRONZE}.exchange_rates")
        .select(
            F.upper(F.trim("currency_code")).alias("currency_code"),
            F.trim("currency_name").alias("currency_name"),
            "rate_date",
            "unit",
            F.col("buy_rate").alias("buy_rate_quoted"),
            F.col("sell_rate").alias("sell_rate_quoted"),
            "buy_rate",
            "sell_rate",
            "ingested_at",
            "source_file",
            "_rescued_data",
        )
        .withColumn("buy_rate_per_unit", F.round(F.col("buy_rate") / F.col("unit"), 6))
        .withColumn("sell_rate_per_unit", F.round(F.col("sell_rate") / F.col("unit"), 6))
        .withColumn("mid_rate_per_unit", F.round((F.col("buy_rate") + F.col("sell_rate")) / (2 * F.col("unit")), 6))
    )


dp.create_streaming_table(
    name="exchange_rates",
    comment="Silver exchange rates - one row per currency_code and rate_date, normalized to per-1-unit rates.",
)

dp.create_auto_cdc_flow(
    target="exchange_rates",
    source="exchange_rates_clean_v",
    keys=["currency_code", "rate_date"],
    sequence_by=F.struct("ingested_at", "source_file"),
    except_column_list=["_rescued_data", "buy_rate", "sell_rate"],
    stored_as_scd_type=1,
)

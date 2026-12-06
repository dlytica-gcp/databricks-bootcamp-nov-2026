from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE = f"{spark.conf.get('bronze_catalog', 'dev_bronze')}.{spark.conf.get('bronze_schema', 'banking')}"


@dp.temporary_view(
    name="exchange_rates_clean",
    comment="Typed exchange rates normalized to NPR per 1 unit of foreign currency.",
)
@dp.expect_all_or_drop({
    "rate_date_not_null": "rate_date IS NOT NULL",
    "currency_code_not_null": "currency_code IS NOT NULL",
    "positive_unit": "unit > 0",
    "positive_buy_rate": "buy_rate > 0",
    "sell_not_below_buy": "sell_rate >= buy_rate",
})
@dp.expect("rate_date_not_future", "rate_date <= current_date()")
def exchange_rates_clean():
    return (
        spark.readStream.table(f"{BRONZE}.exchange_rates")
        .select(
            F.expr("try_cast(trim(rate_date) AS DATE)").alias("rate_date"),
            F.expr("upper(trim(currency_code))").alias("currency_code"),
            F.expr("trim(currency_name)").alias("currency_name"),
            F.expr("try_cast(trim(unit) AS INT)").alias("unit"),
            F.expr("try_cast(trim(buy_rate) AS DECIMAL(18, 6))").alias("buy_rate"),
            F.expr("try_cast(trim(sell_rate) AS DECIMAL(18, 6))").alias("sell_rate"),
            "_source_file",
            "_ingested_at",
        )
        # Source quotes INR per 100 and JPY per 10; normalize every rate to 1 unit
        .withColumn("buy_rate_per_unit", F.expr("CAST(buy_rate / unit AS DECIMAL(18, 6))"))
        .withColumn("sell_rate_per_unit", F.expr("CAST(sell_rate / unit AS DECIMAL(18, 6))"))
        .withColumn("mid_rate_per_unit", F.expr("CAST((buy_rate + sell_rate) / 2 / unit AS DECIMAL(18, 6))"))
    )


dp.create_streaming_table(
    name="exchange_rates",
    comment="One row per rate_date and currency, rates normalized to NPR per 1 unit.",
)

dp.create_auto_cdc_flow(
    target="exchange_rates",
    source="exchange_rates_clean",
    keys=["rate_date", "currency_code"],
    sequence_by=F.struct("_ingested_at", "_source_file"),
    stored_as_scd_type=1,
)

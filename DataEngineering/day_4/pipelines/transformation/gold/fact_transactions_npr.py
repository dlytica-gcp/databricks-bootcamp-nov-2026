from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

SILVER = f"{spark.conf.get('silver_catalog', 'dev_silver')}.{spark.conf.get('silver_schema', 'banking')}"


@dp.materialized_view(
    name="latest_fx_rates",
    private=True,
    comment="Latest mid rate (NPR per 1 unit) per currency, NPR = 1. Used to value balances.",
)
@dp.expect_or_fail("positive_fx_rate", "fx_rate_npr > 0")
def latest_fx_rates():
    fx = spark.read.table(f"{SILVER}.exchange_rates")
    latest = Window.partitionBy("currency_code").orderBy(F.col("rate_date").desc())
    foreign = (
        fx.withColumn("_rn", F.row_number().over(latest))
        .filter("_rn = 1")
        .select("currency_code", F.col("mid_rate_per_unit").alias("fx_rate_npr"), F.col("rate_date").alias("fx_rate_date"))
    )
    npr = spark.range(1).select(
        F.lit("NPR").alias("currency_code"),
        F.lit(1).cast("decimal(18,6)").alias("fx_rate_npr"),
        F.lit(None).cast("date").alias("fx_rate_date"),
    )
    return foreign.unionByName(npr)


@dp.materialized_view(
    name="fact_transactions_npr",
    private=True,
    comment="Silver transactions valued in NPR with the as-of mid rate (latest rate on or before txn_date).",
)
@dp.expect("fx_rate_found", "fx_rate_npr IS NOT NULL")
@dp.expect("positive_amount_npr", "amount_npr > 0")
def fact_transactions_npr():
    txns = spark.read.table(f"{SILVER}.transactions").drop("_source_file", "_ingested_at").alias("t")
    fx = spark.read.table(f"{SILVER}.exchange_rates").select("currency_code", "rate_date", "mid_rate_per_unit").alias("r")

    as_of = Window.partitionBy("t.txn_id").orderBy(F.col("r.rate_date").desc_nulls_last())
    foreign = (
        txns.filter("t.currency <> 'NPR'")
        .join(fx, (F.col("t.currency") == F.col("r.currency_code")) & (F.col("r.rate_date") <= F.col("t.txn_date")), "left")
        .withColumn("_rn", F.row_number().over(as_of))
        .filter("_rn = 1")
        .select("t.*", F.col("r.mid_rate_per_unit").alias("fx_rate_npr"), F.col("r.rate_date").alias("fx_rate_date"))
    )
    local = (
        txns.filter("t.currency = 'NPR'")
        .select("t.*")
        .withColumn("fx_rate_npr", F.lit(1).cast("decimal(18,6)"))
        .withColumn("fx_rate_date", F.col("txn_date"))
    )
    return (
        foreign.unionByName(local)
        .withColumn("amount_npr", F.expr("CAST(amount * fx_rate_npr AS DECIMAL(18, 2))"))
        .withColumn("signed_amount_npr", F.expr("CASE WHEN dr_cr = 'CR' THEN amount_npr ELSE -amount_npr END"))
    )

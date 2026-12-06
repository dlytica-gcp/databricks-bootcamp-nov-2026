from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="daily_transaction_summary",
    comment="Transactions per day and type: counts, success rate and successful credit/debit volume in NPR.",
)
@dp.expect_or_fail("txn_date_not_null", "txn_date IS NOT NULL")
@dp.expect_all({
    "counts_consistent": "successful_txn_count + failed_txn_count = txn_count",
    "valid_success_rate": "success_rate BETWEEN 0 AND 1",
    "non_negative_volumes": "credit_amount_npr >= 0 AND debit_amount_npr >= 0",
    "all_amounts_valued": "unvalued_txn_count = 0",
})
def daily_transaction_summary():
    ok = F.col("status") == "SUCCESS"
    return (
        spark.read.table("fact_transactions_npr")
        .groupBy("txn_date", "txn_type")
        .agg(
            F.count("*").alias("txn_count"),
            F.count_if(ok).alias("successful_txn_count"),
            F.count_if(F.col("status") == "FAILED").alias("failed_txn_count"),
            F.countDistinct("account_id").alias("unique_accounts"),
            F.coalesce(F.sum(F.when(ok & (F.col("dr_cr") == "CR"), F.col("amount_npr"))), F.lit(0)).alias("credit_amount_npr"),
            F.coalesce(F.sum(F.when(ok & (F.col("dr_cr") == "DR"), F.col("amount_npr"))), F.lit(0)).alias("debit_amount_npr"),
            F.avg(F.when(ok, F.col("amount_npr"))).cast("decimal(18,2)").alias("avg_txn_amount_npr"),
            F.count_if(F.col("amount_npr").isNull()).alias("unvalued_txn_count"),
        )
        .withColumn("net_amount_npr", F.col("credit_amount_npr") - F.col("debit_amount_npr"))
        .withColumn("success_rate", F.round(F.col("successful_txn_count") / F.col("txn_count"), 4))
    )

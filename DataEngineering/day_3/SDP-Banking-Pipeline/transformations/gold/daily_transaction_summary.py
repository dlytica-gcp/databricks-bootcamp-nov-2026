from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Gold target location from pipeline configuration (gold_catalog / gold_schema).
GOLD = f"{spark.conf.get('gold_catalog')}.{spark.conf.get('gold_schema')}"

# Gold report: daily transaction KPIs by type, channel and direction (DR/CR).
# Amounts are NPR and count only SUCCESS transactions; counts include all statuses.


@dp.materialized_view(
    name=f"{GOLD}.daily_transaction_summary",
    comment="Daily transaction counts, NPR volumes and failure rate by txn_type, channel and dr_cr.",
    cluster_by=["txn_date"],
)
def daily_transaction_summary():
    return (
        spark.read.table(f"{GOLD}.fact_transactions_npr")
        .groupBy("txn_date", "txn_type", "channel", "dr_cr")
        .agg(
            F.count("*").alias("txn_count"),
            F.count(F.when(F.col("is_success"), 1)).alias("success_count"),
            F.count(F.when(F.col("status") == "FAILED", 1)).alias("failed_count"),
            F.coalesce(F.sum(F.when(F.col("is_success"), F.col("amount_npr"))), F.lit(0).cast("decimal(28,2)")).alias("success_amount_npr"),
            F.countDistinct("account_id").alias("unique_accounts"),
        )
        .withColumn("failure_rate", F.round(F.col("failed_count") / F.col("txn_count"), 4))
        .withColumn(
            "avg_success_amount_npr",
            F.round(F.col("success_amount_npr") / F.nullif(F.col("success_count"), F.lit(0)), 2),
        )
    )

from pyspark import pipelines as dp
from pyspark.sql import functions as F

SILVER = f"{spark.conf.get('silver_catalog', 'dev_silver')}.{spark.conf.get('silver_schema', 'banking')}"


@dp.materialized_view(
    name="account_summary",
    comment="One row per account: owner, product, branch, NPR balance and successful transaction activity.",
)
@dp.expect_or_fail("account_id_not_null", "account_id IS NOT NULL")
@dp.expect_all({
    "customer_exists": "customer_name IS NOT NULL",
    "product_exists": "product_name IS NOT NULL",
    "branch_exists": "branch_name IS NOT NULL",
    "balance_valued_in_npr": "current_balance_npr IS NOT NULL",
    "non_negative_balance": "current_balance_npr >= 0",
    "closed_account_zero_balance": "status <> 'CLOSED' OR current_balance_npr = 0",
    "txn_counts_consistent": "successful_txn_count + failed_txn_count = total_txn_count",
})
def account_summary():
    accounts = spark.read.table(f"{SILVER}.accounts").drop("_source_file", "_ingested_at")
    customers = (
        spark.read.table(f"{SILVER}.customers").filter("__END_AT IS NULL")
        .select("customer_id", F.col("full_name").alias("customer_name"), "customer_segment")
    )
    products = (
        spark.read.table(f"{SILVER}.products").filter("__END_AT IS NULL")
        .select("product_id", "product_name", "product_category", F.col("interest_rate").alias("product_interest_rate"))
    )
    branches = spark.read.table(f"{SILVER}.branches").select("branch_id", "branch_name", "province")
    fx = spark.read.table("latest_fx_rates").select(F.col("currency_code").alias("currency"), "fx_rate_npr")

    txn_stats = (
        spark.read.table("fact_transactions_npr")
        .groupBy("account_id")
        .agg(
            F.count("*").alias("total_txn_count"),
            F.count_if(F.col("status") == "SUCCESS").alias("successful_txn_count"),
            F.count_if(F.col("status") == "FAILED").alias("failed_txn_count"),
            F.sum(F.when((F.col("status") == "SUCCESS") & (F.col("dr_cr") == "CR"), F.col("amount_npr")).otherwise(0)).alias("total_credit_npr"),
            F.sum(F.when((F.col("status") == "SUCCESS") & (F.col("dr_cr") == "DR"), F.col("amount_npr")).otherwise(0)).alias("total_debit_npr"),
            F.max(F.when(F.col("status") == "SUCCESS", F.col("txn_date"))).alias("last_txn_date"),
        )
    )

    return (
        accounts
        .join(customers, "customer_id", "left")
        .join(products, "product_id", "left")
        .join(branches, "branch_id", "left")
        .join(fx, "currency", "left")
        .join(txn_stats, "account_id", "left")
        .withColumn("current_balance_npr", F.expr("CAST(current_balance * fx_rate_npr AS DECIMAL(18, 2))"))
        .fillna(0, subset=["total_txn_count", "successful_txn_count", "failed_txn_count", "total_credit_npr", "total_debit_npr"])
        .withColumn("net_flow_npr", F.col("total_credit_npr") - F.col("total_debit_npr"))
        .withColumn("days_since_last_txn", F.datediff(F.current_date(), F.col("last_txn_date")))
        .select(
            "account_id", "account_number", "customer_id", "customer_name", "customer_segment",
            "product_id", "product_name", "product_category", "product_interest_rate",
            "branch_id", "branch_name", "province", "status", "open_date", "currency",
            "current_balance", "fx_rate_npr", "current_balance_npr",
            "total_txn_count", "successful_txn_count", "failed_txn_count",
            "total_credit_npr", "total_debit_npr", "net_flow_npr", "last_txn_date", "days_since_last_txn",
            F.col("updated_at").alias("account_updated_at"),
        )
    )

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Gold target location from pipeline configuration (gold_catalog / gold_schema).
GOLD = f"{spark.conf.get('gold_catalog')}.{spark.conf.get('gold_schema')}"
SILVER = f"{spark.conf.get('silver_catalog')}.{spark.conf.get('silver_schema')}"

# Gold report: one row per account with balance (account currency and NPR) and
# successful-transaction activity. Balances in foreign currency use the latest mid rate.


@dp.materialized_view(
    name=f"{GOLD}.account_summary",
    comment="Per-account balance (NPR) and successful transaction activity with customer, product and branch attributes.",
)
def account_summary():
    accounts = spark.read.table(f"{SILVER}.accounts")

    latest_fx = (
        spark.read.table(f"{SILVER}.exchange_rates")
        .groupBy("currency_code")
        .agg(F.max_by("mid_rate_per_unit", "rate_date").alias("latest_fx_rate"))
    )

    txn_stats = (
        spark.read.table(f"{GOLD}.fact_transactions_npr")
        .filter("is_success")
        .groupBy("account_id")
        .agg(
            F.count("*").alias("txn_count"),
            F.coalesce(F.sum(F.when(F.col("dr_cr") == "CR", F.col("amount_npr"))), F.lit(0)).alias("total_credit_npr"),
            F.coalesce(F.sum(F.when(F.col("dr_cr") == "DR", F.col("amount_npr"))), F.lit(0)).alias("total_debit_npr"),
            F.sum("signed_amount_npr").alias("net_flow_npr"),
            F.min("txn_date").alias("first_txn_date"),
            F.max("txn_ts").alias("last_txn_ts"),
        )
    )

    customers = (
        spark.read.table(f"{SILVER}.customers")
        .filter("__END_AT IS NULL")
        .select("customer_id", F.col("full_name").alias("customer_name"), "customer_type", "customer_segment")
    )
    products = (
        spark.read.table(f"{SILVER}.products")
        .filter("__END_AT IS NULL")
        .select("product_id", "product_name", "product_type", F.col("interest_rate").alias("current_interest_rate"))
    )
    branches = spark.read.table(f"{SILVER}.branches").select("branch_id", "branch_name", "province")

    fx = F.when(F.col("currency") == "NPR", F.lit(1.0)).otherwise(F.col("latest_fx_rate"))

    return (
        accounts.join(latest_fx, accounts.currency == latest_fx.currency_code, "left")
        .join(txn_stats, "account_id", "left")
        .join(customers, "customer_id", "left")
        .join(products, "product_id", "left")
        .join(branches, "branch_id", "left")
        .select(
            "account_id",
            "account_number",
            "customer_id",
            "customer_name",
            "customer_type",
            "customer_segment",
            "product_id",
            "product_name",
            "product_type",
            "current_interest_rate",
            "branch_id",
            "branch_name",
            "province",
            F.col("status").alias("account_status"),
            (F.col("status") == "DORMANT").alias("is_dormant"),
            "open_date",
            "currency",
            F.col("current_balance").cast("decimal(18,2)").alias("current_balance"),
            F.round(F.col("current_balance") * fx, 2).cast("decimal(18,2)").alias("current_balance_npr"),
            F.coalesce(F.col("txn_count"), F.lit(0)).alias("txn_count"),
            F.coalesce(F.col("total_credit_npr"), F.lit(0)).cast("decimal(18,2)").alias("total_credit_npr"),
            F.coalesce(F.col("total_debit_npr"), F.lit(0)).cast("decimal(18,2)").alias("total_debit_npr"),
            F.coalesce(F.col("net_flow_npr"), F.lit(0)).cast("decimal(18,2)").alias("net_flow_npr"),
            "first_txn_date",
            "last_txn_ts",
            F.col("updated_at").alias("account_updated_at"),
        )
    )

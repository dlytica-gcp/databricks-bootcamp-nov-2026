from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Gold target location from pipeline configuration (gold_catalog / gold_schema).
GOLD = f"{spark.conf.get('gold_catalog')}.{spark.conf.get('gold_schema')}"
SILVER = f"{spark.conf.get('silver_catalog')}.{spark.conf.get('silver_schema')}"

# Gold report: one row per branch with deposit base, loan book and successful
# transaction volume (attributed via the account's home branch).


@dp.materialized_view(
    name=f"{GOLD}.branch_performance",
    comment="Per-branch deposits (NPR), loan book, overdue exposure and transaction volume.",
)
def branch_performance():
    branches = spark.read.table(f"{SILVER}.branches")

    deposits = (
        spark.read.table(f"{GOLD}.account_summary")
        .groupBy("branch_id")
        .agg(
            F.count("*").alias("total_accounts"),
            F.count(F.when(F.col("account_status") == "ACTIVE", 1)).alias("active_accounts"),
            F.count(F.when(F.col("account_status") == "DORMANT", 1)).alias("dormant_accounts"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.sum("current_balance_npr").alias("total_deposits_npr"),
        )
    )

    loan_stats = (
        spark.read.table(f"{SILVER}.loans")
        .groupBy("branch_id")
        .agg(
            F.count("*").alias("total_loans"),
            F.count(F.when(F.col("status") == "OVERDUE", 1)).alias("overdue_loans"),
            F.sum(F.col("sanctioned_amount").cast("decimal(18,2)")).alias("total_sanctioned_npr"),
            F.sum(F.col("outstanding_principal").cast("decimal(18,2)")).alias("total_outstanding_npr"),
            F.sum(
                F.when(F.col("status") == "OVERDUE", F.col("outstanding_principal").cast("decimal(18,2)"))
            ).alias("overdue_outstanding_npr"),
        )
    )

    txn_stats = (
        spark.read.table(f"{GOLD}.fact_transactions_npr")
        .filter("is_success AND branch_id IS NOT NULL")
        .groupBy("branch_id")
        .agg(
            F.count("*").alias("txn_count"),
            F.sum("amount_npr").alias("txn_volume_npr"),
            F.coalesce(F.sum(F.when(F.col("dr_cr") == "CR", F.col("amount_npr"))), F.lit(0)).alias("credit_volume_npr"),
            F.coalesce(F.sum(F.when(F.col("dr_cr") == "DR", F.col("amount_npr"))), F.lit(0)).alias("debit_volume_npr"),
        )
    )

    zero = F.lit(0)
    dec0 = F.lit(0).cast("decimal(18,2)")
    deposits_npr = F.coalesce("total_deposits_npr", dec0)
    outstanding_npr = F.coalesce("total_outstanding_npr", dec0)

    return (
        branches.join(deposits, "branch_id", "left")
        .join(loan_stats, "branch_id", "left")
        .join(txn_stats, "branch_id", "left")
        .select(
            "branch_id",
            "branch_name",
            "branch_type",
            "city",
            "district",
            "province",
            F.col("status").alias("branch_status"),
            "opened_date",
            F.coalesce("total_accounts", zero).alias("total_accounts"),
            F.coalesce("active_accounts", zero).alias("active_accounts"),
            F.coalesce("dormant_accounts", zero).alias("dormant_accounts"),
            F.coalesce("unique_customers", zero).alias("unique_customers"),
            deposits_npr.cast("decimal(18,2)").alias("total_deposits_npr"),
            F.coalesce("total_loans", zero).alias("total_loans"),
            F.coalesce("overdue_loans", zero).alias("overdue_loans"),
            F.coalesce("total_sanctioned_npr", dec0).cast("decimal(18,2)").alias("total_sanctioned_npr"),
            outstanding_npr.cast("decimal(18,2)").alias("total_outstanding_npr"),
            F.coalesce("overdue_outstanding_npr", dec0).cast("decimal(18,2)").alias("overdue_outstanding_npr"),
            F.round(outstanding_npr / F.nullif(deposits_npr, dec0), 4).alias("loan_to_deposit_ratio"),
            F.coalesce("txn_count", zero).alias("txn_count"),
            F.coalesce("txn_volume_npr", dec0).cast("decimal(18,2)").alias("txn_volume_npr"),
            F.coalesce("credit_volume_npr", dec0).cast("decimal(18,2)").alias("credit_volume_npr"),
            F.coalesce("debit_volume_npr", dec0).cast("decimal(18,2)").alias("debit_volume_npr"),
        )
    )

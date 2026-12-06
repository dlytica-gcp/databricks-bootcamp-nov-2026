from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

SILVER = f"{spark.conf.get('silver_catalog', 'dev_silver')}.{spark.conf.get('silver_schema', 'banking')}"


@dp.materialized_view(
    name="branch_performance",
    comment="One row per branch: accounts, deposits, transaction volume and loan book quality (NPR).",
)
@dp.expect_or_fail("branch_id_not_null", "branch_id IS NOT NULL")
@dp.expect_all({
    "active_within_total_accounts": "active_accounts <= total_accounts",
    "non_negative_deposits": "total_balance_npr >= 0",
    "overdue_within_total_loans": "overdue_loans <= total_loans",
    "valid_overdue_ratio": "overdue_loan_ratio IS NULL OR overdue_loan_ratio BETWEEN 0 AND 1",
    "outstanding_within_sanctioned": "outstanding_principal_npr <= sanctioned_amount_npr",
})
def branch_performance():
    branches = spark.read.table(f"{SILVER}.branches").select(
        "branch_id", "branch_name", "branch_type", "province", "district", "city", "opened_date",
        F.col("status").alias("branch_status"),
    )

    account_stats = (
        spark.read.table("account_summary")
        .groupBy("branch_id")
        .agg(
            F.count("*").alias("total_accounts"),
            F.count_if(F.col("status") == "ACTIVE").alias("active_accounts"),
            F.count_if(F.col("status") == "DORMANT").alias("dormant_accounts"),
            F.countDistinct("customer_id").alias("total_customers"),
            F.sum("current_balance_npr").alias("total_balance_npr"),
            F.sum("successful_txn_count").alias("successful_txn_count"),
            F.sum("total_credit_npr").alias("total_credit_npr"),
            F.sum("total_debit_npr").alias("total_debit_npr"),
        )
    )

    loan_stats = (
        spark.read.table(f"{SILVER}.loans")
        .groupBy("branch_id")
        .agg(
            F.count("*").alias("total_loans"),
            F.count_if(F.col("status") == "ACTIVE").alias("active_loans"),
            F.count_if(F.col("status") == "OVERDUE").alias("overdue_loans"),
            F.sum("sanctioned_amount").alias("sanctioned_amount_npr"),
            F.sum(F.when(F.col("status") != "CLOSED", F.col("outstanding_principal")).otherwise(0)).alias("outstanding_principal_npr"),
        )
    )

    count_cols = [
        "total_accounts", "active_accounts", "dormant_accounts", "total_customers", "total_balance_npr",
        "successful_txn_count", "total_credit_npr", "total_debit_npr",
        "total_loans", "active_loans", "overdue_loans", "sanctioned_amount_npr", "outstanding_principal_npr",
    ]
    return (
        branches
        .join(account_stats, "branch_id", "left")
        .join(loan_stats, "branch_id", "left")
        .fillna(0, subset=count_cols)
        .withColumn("net_flow_npr", F.col("total_credit_npr") - F.col("total_debit_npr"))
        .withColumn(
            "overdue_loan_ratio",
            F.when(F.col("total_loans") > 0, F.round(F.col("overdue_loans") / F.col("total_loans"), 4)),
        )
        .withColumn("balance_rank", F.dense_rank().over(Window.orderBy(F.col("total_balance_npr").desc())))
    )

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Gold target location from pipeline configuration (gold_catalog / gold_schema).
GOLD = f"{spark.conf.get('gold_catalog')}.{spark.conf.get('gold_schema')}"
SILVER = f"{spark.conf.get('silver_catalog')}.{spark.conf.get('silver_schema')}"

# Gold report: one row per current customer combining profile, deposits, loans and
# repayment behaviour. Sensitive IDs (citizenship_no, pan_no) are intentionally excluded.


@dp.materialized_view(
    name=f"{GOLD}.customer_360",
    comment="Customer 360: current profile, deposit holdings (NPR), loan exposure and repayment behaviour.",
)
def customer_360():
    customers = spark.read.table(f"{SILVER}.customers").filter("__END_AT IS NULL")

    deposits = (
        spark.read.table(f"{GOLD}.account_summary")
        .groupBy("customer_id")
        .agg(
            F.count("*").alias("total_accounts"),
            F.count(F.when(F.col("account_status") == "ACTIVE", 1)).alias("active_accounts"),
            F.count(F.when(F.col("account_status") == "DORMANT", 1)).alias("dormant_accounts"),
            F.count(F.when(F.col("account_status") == "CLOSED", 1)).alias("closed_accounts"),
            F.sum("current_balance_npr").alias("total_deposit_balance_npr"),
            F.sum("txn_count").alias("txn_count"),
            F.sum("total_credit_npr").alias("total_credit_npr"),
            F.sum("total_debit_npr").alias("total_debit_npr"),
            F.max("last_txn_ts").alias("last_txn_ts"),
        )
    )

    loans = spark.read.table(f"{SILVER}.loans")
    loan_stats = loans.groupBy("customer_id").agg(
        F.count("*").alias("total_loans"),
        F.count(F.when(F.col("status").isin("ACTIVE", "OVERDUE"), 1)).alias("open_loans"),
        F.count(F.when(F.col("status") == "OVERDUE", 1)).alias("overdue_loans"),
        F.sum(F.col("sanctioned_amount").cast("decimal(18,2)")).alias("total_sanctioned_npr"),
        F.sum(F.col("outstanding_principal").cast("decimal(18,2)")).alias("total_outstanding_npr"),
    )

    repay_stats = (
        spark.read.table(f"{SILVER}.loan_repayments")
        .join(loans.select("loan_id", "customer_id"), "loan_id", "inner")
        .groupBy("customer_id")
        .agg(
            F.count("*").alias("installments_due"),
            F.count(F.when(F.col("status") == "LATE", 1)).alias("late_installments"),
            F.count(F.when(F.col("status") == "PARTIAL", 1)).alias("partial_installments"),
            F.count(F.when(F.col("status") == "MISSED", 1)).alias("missed_installments"),
        )
    )

    zero = F.lit(0)
    dec0 = F.lit(0).cast("decimal(18,2)")

    return (
        customers.join(deposits, "customer_id", "left")
        .join(loan_stats, "customer_id", "left")
        .join(repay_stats, "customer_id", "left")
        .select(
            "customer_id",
            "full_name",
            "customer_type",
            "customer_segment",
            "gender",
            "date_of_birth",
            "occupation",
            "kyc_status",
            "email",
            "email_verified",
            "mobile_no",
            "city",
            "district",
            "province",
            "onboarding_date",
            F.coalesce("total_accounts", zero).alias("total_accounts"),
            F.coalesce("active_accounts", zero).alias("active_accounts"),
            F.coalesce("dormant_accounts", zero).alias("dormant_accounts"),
            F.coalesce("closed_accounts", zero).alias("closed_accounts"),
            F.coalesce("total_deposit_balance_npr", dec0).cast("decimal(18,2)").alias("total_deposit_balance_npr"),
            F.coalesce("txn_count", zero).alias("txn_count"),
            F.coalesce("total_credit_npr", dec0).cast("decimal(18,2)").alias("total_credit_npr"),
            F.coalesce("total_debit_npr", dec0).cast("decimal(18,2)").alias("total_debit_npr"),
            "last_txn_ts",
            F.coalesce("total_loans", zero).alias("total_loans"),
            F.coalesce("open_loans", zero).alias("open_loans"),
            F.coalesce("overdue_loans", zero).alias("overdue_loans"),
            F.coalesce("total_sanctioned_npr", dec0).cast("decimal(18,2)").alias("total_sanctioned_npr"),
            F.coalesce("total_outstanding_npr", dec0).cast("decimal(18,2)").alias("total_outstanding_npr"),
            (F.coalesce("total_deposit_balance_npr", dec0) - F.coalesce("total_outstanding_npr", dec0))
            .cast("decimal(18,2)")
            .alias("net_position_npr"),
            F.coalesce("installments_due", zero).alias("installments_due"),
            F.coalesce("late_installments", zero).alias("late_installments"),
            F.coalesce("partial_installments", zero).alias("partial_installments"),
            F.coalesce("missed_installments", zero).alias("missed_installments"),
        )
    )

from pyspark import pipelines as dp
from pyspark.sql import functions as F

SILVER = f"{spark.conf.get('silver_catalog', 'dev_silver')}.{spark.conf.get('silver_schema', 'banking')}"


@dp.materialized_view(
    name="customer_360",
    comment="One row per current customer: profile, deposits, activity, loans, repayment behaviour and risk band (NPR).",
)
@dp.expect_or_fail("customer_id_not_null", "customer_id IS NOT NULL")
@dp.expect_all({
    "active_within_total_accounts": "active_accounts <= total_accounts",
    "non_negative_total_balance": "total_balance_npr >= 0",
    "verified_kyc_for_active_accounts": "active_accounts = 0 OR kyc_status = 'VERIFIED'",
    "valid_age": "age IS NULL OR age BETWEEN 0 AND 120",
    "valid_risk_band": "risk_band IN ('LOW', 'MEDIUM', 'HIGH')",
})
def customer_360():
    customers = (
        spark.read.table(f"{SILVER}.customers").filter("__END_AT IS NULL")
        .select(
            "customer_id", "full_name", "customer_type", "gender", "date_of_birth", "mobile_no", "email",
            "province", "district", "city", "occupation", "customer_segment", "kyc_status", "onboarding_date",
        )
    )

    account_stats = (
        spark.read.table("account_summary")
        .groupBy("customer_id")
        .agg(
            F.count("*").alias("total_accounts"),
            F.count_if(F.col("status") == "ACTIVE").alias("active_accounts"),
            F.sum("current_balance_npr").alias("total_balance_npr"),
            F.sum("successful_txn_count").alias("successful_txn_count"),
            F.sum("total_credit_npr").alias("total_credit_npr"),
            F.sum("total_debit_npr").alias("total_debit_npr"),
            F.max("last_txn_date").alias("last_txn_date"),
        )
    )

    loans = spark.read.table(f"{SILVER}.loans")
    loan_stats = loans.groupBy("customer_id").agg(
        F.count("*").alias("total_loans"),
        F.count_if(F.col("status") == "OVERDUE").alias("overdue_loans"),
        F.sum(F.when(F.col("status") != "CLOSED", F.col("outstanding_principal")).otherwise(0)).alias("outstanding_principal_npr"),
    )

    repayment_stats = (
        spark.read.table(f"{SILVER}.loan_repayments")
        .join(loans.select("loan_id", "customer_id"), "loan_id")
        .groupBy("customer_id")
        .agg(
            F.count_if(F.col("status") == "MISSED").alias("missed_installments"),
            F.count_if(F.col("status") == "LATE").alias("late_installments"),
            F.sum("penalty_paid").alias("total_penalty_paid_npr"),
        )
    )

    count_cols = [
        "total_accounts", "active_accounts", "total_balance_npr", "successful_txn_count", "total_credit_npr",
        "total_debit_npr", "total_loans", "overdue_loans", "outstanding_principal_npr",
        "missed_installments", "late_installments", "total_penalty_paid_npr",
    ]
    return (
        customers
        .join(account_stats, "customer_id", "left")
        .join(loan_stats, "customer_id", "left")
        .join(repayment_stats, "customer_id", "left")
        .fillna(0, subset=count_cols)
        .withColumn("age", F.floor(F.months_between(F.current_date(), F.col("date_of_birth")) / 12).cast("int"))
        .withColumn("tenure_years", F.round(F.months_between(F.current_date(), F.col("onboarding_date")) / 12, 1))
        .withColumn("net_worth_with_bank_npr", F.col("total_balance_npr") - F.col("outstanding_principal_npr"))
        .withColumn(
            "risk_band",
            F.when((F.col("overdue_loans") > 0) | (F.col("missed_installments") > 0), "HIGH")
            .when(F.col("late_installments") > 0, "MEDIUM")
            .otherwise("LOW"),
        )
    )

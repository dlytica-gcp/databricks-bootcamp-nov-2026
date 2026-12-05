from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Gold target location from pipeline configuration (gold_catalog / gold_schema).
GOLD = f"{spark.conf.get('gold_catalog')}.{spark.conf.get('gold_schema')}"
SILVER = f"{spark.conf.get('silver_catalog')}.{spark.conf.get('silver_schema')}"


# Gold report: one row per loan with EMI repayment behaviour.
# arrears_npr = EMIs due minus principal+interest actually paid (floored at 0; penalties excluded).


@dp.materialized_view(
    name=f"{GOLD}.loan_repayment_performance",
    comment="Per-loan EMI performance: installments by status, on-time rate, collections and arrears (NPR).",
)
def loan_repayment_performance():
    loans = spark.read.table(f"{SILVER}.loans")
    customers = (
        spark.read.table(f"{SILVER}.customers")
        .filter("__END_AT IS NULL")
        .select("customer_id", F.col("full_name").alias("customer_name"), "customer_segment")
    )
    products = (
        spark.read.table(f"{SILVER}.products")
        .filter("__END_AT IS NULL")
        .select("product_id", "product_name", "product_type")
    )

    def dsum(c):
        return F.sum(F.col(c).cast("decimal(18,2)"))

    repay = (
        spark.read.table(f"{SILVER}.loan_repayments")
        .groupBy("loan_id")
        .agg(
            F.count("*").alias("installments_due"),
            F.count(F.when(F.col("status") == "PAID", 1)).alias("paid_on_time"),
            F.count(F.when(F.col("status") == "LATE", 1)).alias("paid_late"),
            F.count(F.when(F.col("status") == "PARTIAL", 1)).alias("partial_payments"),
            F.count(F.when(F.col("status") == "MISSED", 1)).alias("missed_payments"),
            dsum("emi_amount").alias("total_emi_due_npr"),
            dsum("principal_paid").alias("total_principal_paid_npr"),
            dsum("interest_paid").alias("total_interest_paid_npr"),
            dsum("penalty_paid").alias("total_penalty_paid_npr"),
            F.max("due_date").alias("last_due_date"),
            F.max("paid_date").alias("last_paid_date"),
        )
    )

    zero = F.lit(0)
    dec0 = F.lit(0).cast("decimal(18,2)")
    principal = F.coalesce("total_principal_paid_npr", dec0)
    interest = F.coalesce("total_interest_paid_npr", dec0)
    penalty = F.coalesce("total_penalty_paid_npr", dec0)
    emi_due = F.coalesce("total_emi_due_npr", dec0)
    due_cnt = F.coalesce("installments_due", zero)

    return (
        loans.join(repay, "loan_id", "left")
        .join(customers, "customer_id", "left")
        .join(products, "product_id", "left")
        .select(
            "loan_id",
            "customer_id",
            "customer_name",
            "customer_segment",
            "product_id",
            "product_name",
            "product_type",
            "branch_id",
            F.col("status").alias("loan_status"),
            "disbursement_date",
            "maturity_date",
            "tenure_months",
            "interest_rate",
            F.col("sanctioned_amount").cast("decimal(18,2)").alias("sanctioned_amount_npr"),
            F.col("outstanding_principal").cast("decimal(18,2)").alias("outstanding_principal_npr"),
            due_cnt.alias("installments_due"),
            F.coalesce("paid_on_time", zero).alias("paid_on_time"),
            F.coalesce("paid_late", zero).alias("paid_late"),
            F.coalesce("partial_payments", zero).alias("partial_payments"),
            F.coalesce("missed_payments", zero).alias("missed_payments"),
            F.round(F.coalesce("paid_on_time", zero) / F.nullif(due_cnt, zero), 4).alias("on_time_rate"),
            emi_due.alias("total_emi_due_npr"),
            principal.alias("total_principal_paid_npr"),
            interest.alias("total_interest_paid_npr"),
            penalty.alias("total_penalty_paid_npr"),
            (principal + interest + penalty).cast("decimal(18,2)").alias("total_collected_npr"),
            F.greatest(emi_due - principal - interest, dec0).cast("decimal(18,2)").alias("arrears_npr"),
            "last_due_date",
            "last_paid_date",
        )
    )

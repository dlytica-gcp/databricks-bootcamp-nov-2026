from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Gold target location from pipeline configuration (gold_catalog / gold_schema).
GOLD = f"{spark.conf.get('gold_catalog')}.{spark.conf.get('gold_schema')}"
SILVER = f"{spark.conf.get('silver_catalog')}.{spark.conf.get('silver_schema')}"

# Gold report: one row per product (current version) with deposit and loan uptake,
# plus rate-change history from the SCD Type 2 products table.


@dp.materialized_view(
    name=f"{GOLD}.product_summary",
    comment="Per-product uptake: accounts and balances (NPR) for deposits, loans and outstanding for lending, rate history.",
)
def product_summary():
    all_versions = spark.read.table(f"{SILVER}.products")
    current = all_versions.filter("__END_AT IS NULL")

    history = all_versions.groupBy("product_id").agg(
        F.count("*").alias("version_count"),
        F.min_by("interest_rate", "__START_AT").alias("original_interest_rate"),
        F.max("__START_AT").alias("current_version_since"),
    )

    deposits = (
        spark.read.table(f"{GOLD}.account_summary")
        .groupBy("product_id")
        .agg(
            F.count("*").alias("account_count"),
            F.count(F.when(F.col("account_status") == "ACTIVE", 1)).alias("active_accounts"),
            F.count(F.when(F.col("account_status") == "DORMANT", 1)).alias("dormant_accounts"),
            F.sum("current_balance_npr").alias("total_balance_npr"),
        )
    )

    lending = (
        spark.read.table(f"{SILVER}.loans")
        .groupBy("product_id")
        .agg(
            F.count("*").alias("loan_count"),
            F.count(F.when(F.col("status") == "OVERDUE", 1)).alias("overdue_loans"),
            F.sum(F.col("sanctioned_amount").cast("decimal(18,2)")).alias("total_sanctioned_npr"),
            F.sum(F.col("outstanding_principal").cast("decimal(18,2)")).alias("total_outstanding_npr"),
        )
    )

    zero = F.lit(0)
    dec0 = F.lit(0).cast("decimal(18,2)")

    return (
        current.join(history, "product_id", "left")
        .join(deposits, "product_id", "left")
        .join(lending, "product_id", "left")
        .select(
            "product_id",
            "product_name",
            "product_category",
            "product_type",
            "currency",
            F.col("status").alias("product_status"),
            "launch_date",
            F.col("interest_rate").alias("current_interest_rate"),
            "original_interest_rate",
            (F.col("version_count") - 1).alias("rate_change_count"),
            "current_version_since",
            "min_balance",
            F.coalesce("account_count", zero).alias("account_count"),
            F.coalesce("active_accounts", zero).alias("active_accounts"),
            F.coalesce("dormant_accounts", zero).alias("dormant_accounts"),
            F.coalesce("total_balance_npr", dec0).cast("decimal(18,2)").alias("total_balance_npr"),
            F.coalesce("loan_count", zero).alias("loan_count"),
            F.coalesce("overdue_loans", zero).alias("overdue_loans"),
            F.coalesce("total_sanctioned_npr", dec0).cast("decimal(18,2)").alias("total_sanctioned_npr"),
            F.coalesce("total_outstanding_npr", dec0).cast("decimal(18,2)").alias("total_outstanding_npr"),
        )
    )

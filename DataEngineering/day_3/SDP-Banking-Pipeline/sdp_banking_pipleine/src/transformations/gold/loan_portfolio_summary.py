from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Gold target location from pipeline configuration (gold_catalog / gold_schema).
GOLD = f"{spark.conf.get('gold_catalog')}.{spark.conf.get('gold_schema')}"
SILVER = f"{spark.conf.get('silver_catalog')}.{spark.conf.get('silver_schema')}"


# Gold report: loan book by product, loan status and branch.


@dp.materialized_view(
    name=f"{GOLD}.loan_portfolio_summary",
    comment="Loan portfolio by product, loan status and branch: counts, sanctioned/outstanding (NPR) and rates.",
)
def loan_portfolio_summary():
    loans = spark.read.table(f"{SILVER}.loans")
    products = (
        spark.read.table(f"{SILVER}.products")
        .filter("__END_AT IS NULL")
        .select("product_id", "product_name", "product_type")
    )
    branches = spark.read.table(f"{SILVER}.branches").select("branch_id", "branch_name", "province")

    outstanding = F.col("outstanding_principal").cast("decimal(18,2)")

    return (
        loans.join(products, "product_id", "left")
        .join(branches, "branch_id", "left")
        .groupBy(
            "product_id",
            "product_name",
            "product_type",
            F.col("status").alias("loan_status"),
            "branch_id",
            "branch_name",
            "province",
        )
        .agg(
            F.count("*").alias("loan_count"),
            F.countDistinct("customer_id").alias("borrower_count"),
            F.sum(F.col("sanctioned_amount").cast("decimal(18,2)")).alias("total_sanctioned_npr"),
            F.sum(outstanding).alias("total_outstanding_npr"),
            F.round(F.avg("interest_rate"), 4).alias("avg_interest_rate"),
            F.round(
                F.sum(F.col("interest_rate") * F.col("outstanding_principal"))
                / F.nullif(F.sum("outstanding_principal"), F.lit(0.0)),
                4,
            ).alias("weighted_avg_interest_rate"),
            F.round(F.avg("tenure_months"), 1).alias("avg_tenure_months"),
            F.min("disbursement_date").alias("first_disbursement_date"),
            F.max("disbursement_date").alias("last_disbursement_date"),
        )
        .withColumn(
            "outstanding_ratio",
            F.round(F.col("total_outstanding_npr") / F.nullif(F.col("total_sanctioned_npr"), F.lit(0)), 4),
        )
    )

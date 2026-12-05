from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Gold target location from pipeline configuration (gold_catalog / gold_schema).
GOLD = f"{spark.conf.get('gold_catalog')}.{spark.conf.get('gold_schema')}"
SILVER = f"{spark.conf.get('silver_catalog')}.{spark.conf.get('silver_schema')}"


# Gold fact: one row per transaction (all statuses), enriched with account / customer /
# product / branch attributes and converted to NPR.
# FX: non-NPR amounts use the latest mid rate (per 1 unit) on or before the txn date, so
# transactions after the last published rate fall back to the most recent available rate.
# Data issues are flagged, not dropped: unknown accounts and txns dated after ingestion.


@dp.materialized_view(
    name=f"{GOLD}.fact_transactions_npr",
    comment="Transaction fact (all statuses) with NPR-converted amounts and dimension attributes.",
    cluster_by=["txn_date"],
)
def fact_transactions_npr():
    txns = spark.read.table(f"{SILVER}.transactions")
    rates = spark.read.table(f"{SILVER}.exchange_rates").select("currency_code", "rate_date", "mid_rate_per_unit")

    # As-of FX rate per non-NPR transaction.
    fx = (
        txns.filter("currency <> 'NPR'")
        .select("txn_id", "currency", "txn_date")
        .join(
            rates,
            (F.col("currency") == F.col("currency_code")) & (F.col("rate_date") <= F.col("txn_date")),
            "inner",
        )
        .groupBy("txn_id")
        .agg(
            F.max_by("mid_rate_per_unit", "rate_date").alias("fx_rate"),
            F.max("rate_date").alias("fx_rate_date"),
        )
    )

    accounts = spark.read.table(f"{SILVER}.accounts").select(
        "account_id",
        "customer_id",
        "product_id",
        "branch_id",
        F.col("status").alias("account_status"),
        F.lit(True).alias("_account_found"),
    )
    customers = (
        spark.read.table(f"{SILVER}.customers")
        .filter("__END_AT IS NULL")
        .select(
            "customer_id",
            F.col("full_name").alias("customer_name"),
            "customer_type",
            "customer_segment",
        )
    )
    products = (
        spark.read.table(f"{SILVER}.products")
        .filter("__END_AT IS NULL")
        .select("product_id", "product_name", "product_type")
    )
    branches = spark.read.table(f"{SILVER}.branches").select("branch_id", "branch_name", "province")

    fx_rate_to_npr = F.when(F.col("currency") == "NPR", F.lit(1.0)).otherwise(F.col("fx_rate"))
    amount_npr = F.round(F.col("amount") * fx_rate_to_npr, 2).cast("decimal(18,2)")

    return (
        txns.join(fx, "txn_id", "left")
        .join(accounts, "account_id", "left")
        .join(customers, "customer_id", "left")
        .join(products, "product_id", "left")
        .join(branches, "branch_id", "left")
        .select(
            "txn_id",
            "txn_ts",
            "txn_date",
            "account_id",
            "customer_id",
            "product_id",
            "branch_id",
            "txn_type",
            "channel",
            "device_type",
            "dr_cr",
            "status",
            (F.col("status") == "SUCCESS").alias("is_success"),
            "currency",
            F.col("amount").cast("decimal(18,2)").alias("amount"),
            fx_rate_to_npr.alias("fx_rate_to_npr"),
            F.when(F.col("currency") == "NPR", F.col("txn_date")).otherwise(F.col("fx_rate_date")).alias("fx_rate_date"),
            amount_npr.alias("amount_npr"),
            F.when(F.col("dr_cr") == "CR", amount_npr).otherwise(-amount_npr).alias("signed_amount_npr"),
            "related_txn_id",
            "narration",
            "account_status",
            "customer_name",
            "customer_type",
            "customer_segment",
            "product_name",
            "product_type",
            "branch_name",
            "province",
            F.col("_account_found").isNull().alias("is_unknown_account"),
            (F.col("txn_ts") > F.col("ingested_at")).alias("is_future_dated"),
        )
    )

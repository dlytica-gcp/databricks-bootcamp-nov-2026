from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

SILVER = f"{spark.conf.get('silver_catalog', 'dev_silver')}.{spark.conf.get('silver_schema', 'banking')}"


@dp.materialized_view(
    name="product_summary",
    comment=(
        "SCD Type 2 product summary: one row per product version (valid_from / valid_to / is_current), "
        "e.g. each interest rate change. Activity columns cover that version's validity window; "
        "portfolio columns (accounts, balances, outstanding) are filled on the current version only."
    ),
)
@dp.expect_or_fail("product_key_not_null", "product_id IS NOT NULL AND valid_from IS NOT NULL")
@dp.expect_all({
    "valid_window": "valid_to IS NULL OR valid_to > valid_from",
    "current_iff_open_ended": "is_current = (valid_to IS NULL)",
    "valid_interest_rate": "interest_rate BETWEEN 0 AND 100",
    "rate_change_matches_previous": "previous_interest_rate IS NULL OR rate_change = interest_rate - previous_interest_rate",
    "portfolio_only_on_current": "is_current OR total_accounts IS NULL",
    "non_negative_period_volume": "period_txn_volume_npr >= 0",
})
def product_summary():
    versions = (
        spark.read.table(f"{SILVER}.products")
        .withColumnRenamed("__START_AT", "valid_from")
        .withColumnRenamed("__END_AT", "valid_to")
        .drop("_source_file", "_ingested_at", "updated_at")
    )
    by_product = Window.partitionBy("product_id").orderBy("valid_from")
    versions = (
        versions
        .withColumn("version_number", F.row_number().over(by_product))
        .withColumn("previous_interest_rate", F.lag("interest_rate").over(by_product))
        .withColumn("rate_change", F.col("interest_rate") - F.col("previous_interest_rate"))
        .withColumn("is_current", F.col("valid_to").isNull())
        .alias("v")
    )

    in_window = lambda ts: (F.col(ts) >= F.col("v.valid_from")) & (
        F.col("v.valid_to").isNull() | (F.col(ts) < F.col("v.valid_to"))
    )

    # Activity during each version window: successful transactions on accounts of the product
    accounts = spark.read.table("account_summary").select("account_id", "product_id")
    txns = (
        spark.read.table("fact_transactions_npr").filter("status = 'SUCCESS'")
        .join(accounts, "account_id")
        .select(F.col("product_id").alias("t_product_id"), "txn_ts", "amount_npr")
    )
    period_txns = (
        versions.join(txns, (F.col("t_product_id") == F.col("v.product_id")) & in_window("txn_ts"))
        .groupBy("v.product_id", "v.valid_from")
        .agg(F.count("*").alias("period_txn_count"), F.sum("amount_npr").alias("period_txn_volume_npr"))
    )

    loans = spark.read.table(f"{SILVER}.loans").select(
        F.col("product_id").alias("l_product_id"), F.col("disbursement_date").cast("timestamp").alias("disbursed_ts"), "sanctioned_amount"
    )
    period_loans = (
        versions.join(loans, (F.col("l_product_id") == F.col("v.product_id")) & in_window("disbursed_ts"))
        .groupBy("v.product_id", "v.valid_from")
        .agg(F.count("*").alias("period_loans_disbursed"), F.sum("sanctioned_amount").alias("period_loan_amount_npr"))
    )

    # Current portfolio, attached to the current version only
    portfolio_accounts = (
        spark.read.table("account_summary").groupBy("product_id").agg(
            F.count("*").alias("total_accounts"),
            F.count_if(F.col("status") == "ACTIVE").alias("active_accounts"),
            F.sum("current_balance_npr").alias("total_balance_npr"),
        )
    )
    portfolio_loans = (
        spark.read.table(f"{SILVER}.loans").groupBy("product_id").agg(
            F.count("*").alias("total_loans"),
            F.sum(F.when(F.col("status") != "CLOSED", F.col("outstanding_principal")).otherwise(0)).alias("outstanding_principal_npr"),
        )
    )
    portfolio = (
        portfolio_accounts.join(portfolio_loans, "product_id", "full_outer")
        .fillna(0)
        .withColumnRenamed("product_id", "p_product_id")
    )

    return (
        versions
        .join(period_txns, ["product_id", "valid_from"], "left")
        .join(period_loans, ["product_id", "valid_from"], "left")
        .fillna(0, subset=["period_txn_count", "period_txn_volume_npr", "period_loans_disbursed", "period_loan_amount_npr"])
        .join(portfolio, (F.col("product_id") == F.col("p_product_id")) & F.col("is_current"), "left")
        .drop("p_product_id")
        .withColumn("product_sk", F.concat_ws("-", "product_id", "version_number"))
        .select(
            "product_sk", "product_id", "version_number", "valid_from", "valid_to", "is_current",
            "product_name", "product_category", "product_type", "currency", "status", "launch_date",
            "interest_rate", "previous_interest_rate", "rate_change", "min_balance",
            "period_txn_count", "period_txn_volume_npr", "period_loans_disbursed", "period_loan_amount_npr",
            "total_accounts", "active_accounts", "total_balance_npr", "total_loans", "outstanding_principal_npr",
        )
    )


@dp.materialized_view(name="product_summary_scd2_check", private=True, comment="Each product must have exactly one current version.")
@dp.expect_or_fail("one_current_version_per_product", "current_versions = 1")
def product_summary_scd2_check():
    return (
        spark.read.table("product_summary")
        .groupBy("product_id")
        .agg(F.count_if(F.col("is_current")).alias("current_versions"))
    )

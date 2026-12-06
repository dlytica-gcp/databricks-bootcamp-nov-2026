from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE = f"{spark.conf.get('bronze_catalog', 'dev_bronze')}.{spark.conf.get('bronze_schema', 'banking')}"


@dp.temporary_view(name="accounts_clean", comment="Trimmed and typed account changes from bronze.")
@dp.expect_all_or_drop({
    "account_id_not_null": "account_id IS NOT NULL",
    "updated_at_not_null": "updated_at IS NOT NULL",
    "valid_status": "status IN ('ACTIVE', 'DORMANT', 'CLOSED')",
    "valid_currency": "currency IN ('NPR', 'USD')",
    "balance_not_null": "current_balance IS NOT NULL",
})
@dp.expect_all({
    "customer_id_not_null": "customer_id IS NOT NULL",
    "product_id_not_null": "product_id IS NOT NULL",
    "branch_id_not_null": "branch_id IS NOT NULL",
    "open_date_not_future": "open_date <= current_date()",
})
def accounts_clean():
    return spark.readStream.table(f"{BRONZE}.accounts").select(
        F.expr("trim(account_id)").alias("account_id"),
        F.expr("trim(account_number)").alias("account_number"),
        F.expr("trim(customer_id)").alias("customer_id"),
        F.expr("trim(product_id)").alias("product_id"),
        F.expr("trim(branch_id)").alias("branch_id"),
        F.expr("try_cast(trim(open_date) AS DATE)").alias("open_date"),
        F.expr("upper(trim(status))").alias("status"),
        F.expr("upper(trim(currency))").alias("currency"),
        F.expr("try_cast(trim(current_balance) AS DECIMAL(18, 2))").alias("current_balance"),
        F.expr("try_cast(trim(updated_at) AS TIMESTAMP)").alias("updated_at"),
        "_source_file",
        "_ingested_at",
    )


dp.create_streaming_table(name="accounts", comment="Current state of each account (SCD Type 1 on updated_at).")

dp.create_auto_cdc_flow(
    target="accounts",
    source="accounts_clean",
    keys=["account_id"],
    sequence_by="updated_at",
    stored_as_scd_type=1,
)

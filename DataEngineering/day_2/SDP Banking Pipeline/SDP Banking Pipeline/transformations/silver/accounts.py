from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Bronze source location from pipeline configuration (bronze_catalog / bronze_schema).
BRONZE = f"{spark.conf.get('bronze_catalog')}.{spark.conf.get('bronze_schema')}"

# Silver accounts: current state (SCD Type 1) per account_id, latest by updated_at.
# Bronze holds new accounts plus status-change versions.


@dp.temporary_view(name="accounts_clean_v")
@dp.expect_all_or_drop({
    "account_id_not_null": "account_id IS NOT NULL",
    "customer_id_not_null": "customer_id IS NOT NULL",
    "product_id_not_null": "product_id IS NOT NULL",
    "updated_at_not_null": "updated_at IS NOT NULL",
})
@dp.expect_all({
    "branch_id_not_null": "branch_id IS NOT NULL",
    "valid_status": "status IN ('ACTIVE', 'DORMANT', 'CLOSED', 'FROZEN')",
    "non_negative_balance": "current_balance >= 0",
    "no_rescued_data": "_rescued_data IS NULL",
})
def accounts_clean_v():
    return (
        spark.readStream.option("skipChangeCommits", "true")
        .table(f"{BRONZE}.accounts")
        .select(
            F.upper(F.trim("account_id")).alias("account_id"),
            F.trim("account_number").alias("account_number"),
            F.upper(F.trim("customer_id")).alias("customer_id"),
            F.upper(F.trim("product_id")).alias("product_id"),
            F.upper(F.trim("branch_id")).alias("branch_id"),
            F.upper(F.trim("status")).alias("status"),
            F.upper(F.trim("currency")).alias("currency"),
            "open_date",
            "current_balance",
            "updated_at",
            "ingested_at",
            "source_file",
            "_rescued_data",
        )
    )


dp.create_streaming_table(
    name="accounts",
    comment="Silver accounts - current state per account_id (SCD Type 1).",
)

dp.create_auto_cdc_flow(
    target="accounts",
    source="accounts_clean_v",
    keys=["account_id"],
    sequence_by="updated_at",
    except_column_list=["_rescued_data"],
    stored_as_scd_type=1,
)

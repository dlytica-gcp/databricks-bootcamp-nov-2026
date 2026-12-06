from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE = f"{spark.conf.get('bronze_catalog', 'dev_bronze')}.{spark.conf.get('bronze_schema', 'banking')}"


@dp.temporary_view(name="transactions_clean", comment="Typed and standardized transactions from bronze.")
@dp.expect_all_or_drop({
    "txn_id_not_null": "txn_id IS NOT NULL",
    "account_id_not_null": "account_id IS NOT NULL",
    "txn_ts_not_null": "txn_ts IS NOT NULL",
    "amount_not_null": "amount IS NOT NULL",
    "positive_amount": "amount > 0",
    "valid_dr_cr": "dr_cr IN ('DR', 'CR')",
    "valid_status": "status IN ('SUCCESS', 'FAILED')",
})
@dp.expect_all({
    "valid_currency": "currency IN ('NPR', 'USD')",
    "txn_ts_not_future": "txn_ts <= current_timestamp()",
    "reversal_has_related_txn": "txn_type <> 'REVERSAL' OR related_txn_id IS NOT NULL",
})
def transactions_clean():
    return (
        spark.readStream.table(f"{BRONZE}.transactions")
        .select(
            F.expr("trim(txn_id)").alias("txn_id"),
            F.expr("trim(account_id)").alias("account_id"),
            F.expr("try_cast(trim(txn_ts) AS TIMESTAMP)").alias("txn_ts"),
            F.expr("upper(trim(txn_type))").alias("txn_type"),
            F.expr("upper(trim(channel))").alias("channel"),
            # Recover comma-formatted amounts such as '1,25,000.00'; 'N/A' becomes NULL and is dropped
            F.expr("try_cast(regexp_replace(trim(amount), ',', '') AS DECIMAL(18, 2))").alias("amount"),
            F.expr("upper(trim(currency))").alias("currency"),
            F.expr("upper(trim(dr_cr))").alias("dr_cr"),
            # Standardize variants such as ' SUCCESS ', 'Success', 'success'
            F.expr("upper(trim(status))").alias("status"),
            F.expr("nullif(trim(related_txn_id), '')").alias("related_txn_id"),
            F.expr("trim(narration)").alias("narration"),
            "_source_file",
            "_ingested_at",
        )
        .withColumn("txn_date", F.to_date("txn_ts"))
        .withColumn("signed_amount", F.expr("CASE WHEN dr_cr = 'CR' THEN amount ELSE -amount END"))
        .withColumn("is_reversal", F.expr("txn_type = 'REVERSAL'"))
    )


dp.create_streaming_table(
    name="transactions",
    comment="Deduplicated transactions: one row per txn_id (latest delivery wins).",
)

# Auto CDC on txn_id removes duplicate deliveries of the same transaction
dp.create_auto_cdc_flow(
    target="transactions",
    source="transactions_clean",
    keys=["txn_id"],
    sequence_by=F.struct("_ingested_at", "_source_file"),
    stored_as_scd_type=1,
)

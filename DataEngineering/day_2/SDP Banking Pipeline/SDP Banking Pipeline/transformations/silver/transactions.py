from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Bronze source location from pipeline configuration (bronze_catalog / bronze_schema).
BRONZE = f"{spark.conf.get('bronze_catalog')}.{spark.conf.get('bronze_schema')}"

# Silver transactions: one row per txn_id.
# Bronze is raw as received (duplicates, late arrivals, bad rows):
#  - strings are trimmed / upper-cased (e.g. ' SUCCESS', 'Success' -> 'SUCCESS')
#  - amounts that failed to parse in bronze (e.g. '1,25,000.00' in _rescued_data) are recovered
#  - invalid rows (null keys, non-positive amount, invalid dr_cr) are dropped by expectations
#  - duplicates are removed by an Auto CDC (SCD Type 1) upsert keyed on txn_id, which
#    is order-independent, so late-arriving records are handled without a watermark.


@dp.temporary_view(name="transactions_clean_v")
@dp.expect_all_or_drop({
    "txn_id_not_null": "txn_id IS NOT NULL",
    "account_id_not_null": "account_id IS NOT NULL",
    "txn_ts_not_null": "txn_ts IS NOT NULL",
    "positive_amount": "amount IS NOT NULL AND amount > 0",
    "valid_dr_cr": "dr_cr IN ('DR', 'CR')",
})
@dp.expect_all({
    "valid_status": "status IN ('SUCCESS', 'FAILED', 'PENDING', 'REVERSED')",
    "currency_not_null": "currency IS NOT NULL",
    "no_rescued_data": "_rescued_data IS NULL",
})
def transactions_clean_v():
    bronze = spark.readStream.option("skipChangeCommits", "true").table(f"{BRONZE}.transactions")
    rescued_amount = F.expr(
        "try_cast(regexp_replace(get_json_object(_rescued_data, '$.amount'), ',', '') AS DOUBLE)"
    )
    return bronze.select(
        F.upper(F.trim("txn_id")).alias("txn_id"),
        F.upper(F.trim("account_id")).alias("account_id"),
        F.nullif(F.upper(F.trim("related_txn_id")), F.lit("")).alias("related_txn_id"),
        "txn_ts",
        F.to_date("txn_ts").alias("txn_date"),
        F.coalesce(F.col("amount"), rescued_amount).alias("amount"),
        F.upper(F.trim("dr_cr")).alias("dr_cr"),
        F.upper(F.trim("currency")).alias("currency"),
        F.upper(F.trim("txn_type")).alias("txn_type"),
        F.upper(F.trim("channel")).alias("channel"),
        F.upper(F.trim("device_type")).alias("device_type"),
        F.trim("narration").alias("narration"),
        F.upper(F.trim("status")).alias("status"),
        "ingested_at",
        "source_file",
        "_rescued_data",
    )


dp.create_streaming_table(
    name="transactions",
    comment="Silver transactions - validated and deduplicated on txn_id.",
    cluster_by=["txn_date"],
)

dp.create_auto_cdc_flow(
    target="transactions",
    source="transactions_clean_v",
    keys=["txn_id"],
    sequence_by=F.struct("ingested_at", "source_file"),
    except_column_list=["_rescued_data"],
    stored_as_scd_type=1,
)

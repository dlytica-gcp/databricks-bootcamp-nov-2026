from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Bronze source location from pipeline configuration (bronze_catalog / bronze_schema).
BRONZE = f"{spark.conf.get('bronze_catalog')}.{spark.conf.get('bronze_schema')}"

# Silver loans: current state (SCD Type 1) per loan_id, latest by updated_at.


@dp.temporary_view(name="loans_clean_v")
@dp.expect_all_or_drop({
    "loan_id_not_null": "loan_id IS NOT NULL",
    "customer_id_not_null": "customer_id IS NOT NULL",
    "product_id_not_null": "product_id IS NOT NULL",
    "updated_at_not_null": "updated_at IS NOT NULL",
    "positive_sanctioned_amount": "sanctioned_amount IS NOT NULL AND sanctioned_amount > 0",
})
@dp.expect_all({
    "branch_id_not_null": "branch_id IS NOT NULL",
    "valid_interest_rate": "interest_rate BETWEEN 0 AND 100",
    "positive_tenure": "tenure_months > 0",
    "valid_outstanding": "outstanding_principal >= 0 AND outstanding_principal <= sanctioned_amount",
    "maturity_after_disbursement": "maturity_date >= disbursement_date",
    "valid_status": "status IN ('ACTIVE', 'OVERDUE', 'CLOSED', 'WRITTEN_OFF')",
    "no_rescued_data": "_rescued_data IS NULL",
})
def loans_clean_v():
    return (
        spark.readStream.option("skipChangeCommits", "true")
        .table(f"{BRONZE}.loans")
        .select(
            F.upper(F.trim("loan_id")).alias("loan_id"),
            F.upper(F.trim("customer_id")).alias("customer_id"),
            F.upper(F.trim("product_id")).alias("product_id"),
            F.upper(F.trim("branch_id")).alias("branch_id"),
            "sanctioned_amount",
            "outstanding_principal",
            "interest_rate",
            "tenure_months",
            "disbursement_date",
            "maturity_date",
            F.trim("collateral_type").alias("collateral_type"),
            F.upper(F.trim("status")).alias("status"),
            "updated_at",
            "ingested_at",
            "source_file",
            "_rescued_data",
        )
    )


dp.create_streaming_table(
    name="loans",
    comment="Silver loans - current state per loan_id (SCD Type 1).",
)

dp.create_auto_cdc_flow(
    target="loans",
    source="loans_clean_v",
    keys=["loan_id"],
    sequence_by="updated_at",
    except_column_list=["_rescued_data"],
    stored_as_scd_type=1,
)

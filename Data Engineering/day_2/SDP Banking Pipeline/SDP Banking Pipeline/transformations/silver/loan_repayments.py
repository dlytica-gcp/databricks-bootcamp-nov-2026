from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Bronze source location from pipeline configuration (bronze_catalog / bronze_schema).
BRONZE = f"{spark.conf.get('bronze_catalog')}.{spark.conf.get('bronze_schema')}"

# Silver loan repayments: current state (SCD Type 1) per repayment_id, latest by updated_at.


@dp.temporary_view(name="loan_repayments_clean_v")
@dp.expect_all_or_drop({
    "repayment_id_not_null": "repayment_id IS NOT NULL",
    "loan_id_not_null": "loan_id IS NOT NULL",
    "updated_at_not_null": "updated_at IS NOT NULL",
    "positive_installment_no": "installment_no IS NOT NULL AND installment_no > 0",
})
@dp.expect_all({
    "due_date_not_null": "due_date IS NOT NULL",
    "non_negative_amounts": "coalesce(emi_amount, 0) >= 0 AND coalesce(principal_paid, 0) >= 0 AND coalesce(interest_paid, 0) >= 0 AND coalesce(penalty_paid, 0) >= 0",
    "valid_status": "status IN ('PAID', 'LATE', 'PARTIAL', 'MISSED', 'DUE')",
    "no_rescued_data": "_rescued_data IS NULL",
})
def loan_repayments_clean_v():
    return (
        spark.readStream.option("skipChangeCommits", "true")
        .table(f"{BRONZE}.loan_repayments")
        .select(
            F.upper(F.trim("repayment_id")).alias("repayment_id"),
            F.upper(F.trim("loan_id")).alias("loan_id"),
            "installment_no",
            "due_date",
            "paid_date",
            "emi_amount",
            "principal_paid",
            "interest_paid",
            "penalty_paid",
            F.upper(F.trim("status")).alias("status"),
            "updated_at",
            "ingested_at",
            "source_file",
            "_rescued_data",
        )
    )


dp.create_streaming_table(
    name="loan_repayments",
    comment="Silver loan repayments - current state per repayment_id (SCD Type 1).",
)

dp.create_auto_cdc_flow(
    target="loan_repayments",
    source="loan_repayments_clean_v",
    keys=["repayment_id"],
    sequence_by="updated_at",
    except_column_list=["_rescued_data"],
    stored_as_scd_type=1,
)

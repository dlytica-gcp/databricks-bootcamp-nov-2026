from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE = f"{spark.conf.get('bronze_catalog', 'dev_bronze')}.{spark.conf.get('bronze_schema', 'banking')}"


@dp.temporary_view(name="loan_repayments_clean", comment="Typed loan installments with derived payment metrics.")
@dp.expect_all_or_drop({
    "repayment_id_not_null": "repayment_id IS NOT NULL",
    "loan_id_not_null": "loan_id IS NOT NULL",
    "updated_at_not_null": "updated_at IS NOT NULL",
    "due_date_not_null": "due_date IS NOT NULL",
    "positive_installment_no": "installment_no > 0",
    "valid_status": "status IN ('PAID', 'LATE', 'PARTIAL', 'MISSED')",
})
@dp.expect_all({
    "non_negative_emi": "emi_amount >= 0",
    "non_negative_payments": "coalesce(principal_paid, 0) >= 0 AND coalesce(interest_paid, 0) >= 0 AND coalesce(penalty_paid, 0) >= 0",
    "paid_date_when_paid": "status IN ('MISSED') OR paid_date IS NOT NULL",
})
def loan_repayments_clean():
    return (
        spark.readStream.table(f"{BRONZE}.loan_repayments")
        .select(
            F.expr("trim(repayment_id)").alias("repayment_id"),
            F.expr("trim(loan_id)").alias("loan_id"),
            F.expr("try_cast(trim(installment_no) AS INT)").alias("installment_no"),
            F.expr("try_cast(trim(due_date) AS DATE)").alias("due_date"),
            F.expr("try_cast(trim(paid_date) AS DATE)").alias("paid_date"),
            F.expr("try_cast(trim(emi_amount) AS DECIMAL(18, 2))").alias("emi_amount"),
            F.expr("try_cast(trim(principal_paid) AS DECIMAL(18, 2))").alias("principal_paid"),
            F.expr("try_cast(trim(interest_paid) AS DECIMAL(18, 2))").alias("interest_paid"),
            F.expr("try_cast(trim(penalty_paid) AS DECIMAL(18, 2))").alias("penalty_paid"),
            F.expr("upper(trim(status))").alias("status"),
            F.expr("try_cast(trim(updated_at) AS TIMESTAMP)").alias("updated_at"),
            "_source_file",
            "_ingested_at",
        )
        .withColumn(
            "total_paid",
            F.expr("coalesce(principal_paid, 0) + coalesce(interest_paid, 0) + coalesce(penalty_paid, 0)"),
        )
        .withColumn("days_late", F.expr("CASE WHEN paid_date > due_date THEN datediff(paid_date, due_date) ELSE 0 END"))
    )


dp.create_streaming_table(
    name="loan_repayments",
    comment="Current state of each loan installment (SCD Type 1 on updated_at).",
)

dp.create_auto_cdc_flow(
    target="loan_repayments",
    source="loan_repayments_clean",
    keys=["repayment_id"],
    sequence_by="updated_at",
    stored_as_scd_type=1,
)

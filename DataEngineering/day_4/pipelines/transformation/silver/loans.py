from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE = f"{spark.conf.get('bronze_catalog', 'dev_bronze')}.{spark.conf.get('bronze_schema', 'banking')}"


@dp.temporary_view(name="loans_clean", comment="Trimmed and typed loan changes from bronze.")
@dp.expect_all_or_drop({
    "loan_id_not_null": "loan_id IS NOT NULL",
    "customer_id_not_null": "customer_id IS NOT NULL",
    "updated_at_not_null": "updated_at IS NOT NULL",
    "positive_sanctioned_amount": "sanctioned_amount > 0",
    "valid_status": "status IN ('ACTIVE', 'OVERDUE', 'CLOSED')",
})
@dp.expect_all({
    "valid_interest_rate": "interest_rate BETWEEN 0 AND 100",
    "positive_tenure": "tenure_months > 0",
    "maturity_after_disbursement": "maturity_date >= disbursement_date",
    "outstanding_within_sanctioned": "outstanding_principal BETWEEN 0 AND sanctioned_amount",
})
def loans_clean():
    return spark.readStream.table(f"{BRONZE}.loans").select(
        F.expr("trim(loan_id)").alias("loan_id"),
        F.expr("trim(customer_id)").alias("customer_id"),
        F.expr("trim(product_id)").alias("product_id"),
        F.expr("trim(branch_id)").alias("branch_id"),
        F.expr("try_cast(trim(sanctioned_amount) AS DECIMAL(18, 2))").alias("sanctioned_amount"),
        F.expr("try_cast(trim(interest_rate) AS DECIMAL(5, 2))").alias("interest_rate"),
        F.expr("try_cast(trim(tenure_months) AS INT)").alias("tenure_months"),
        F.expr("try_cast(trim(disbursement_date) AS DATE)").alias("disbursement_date"),
        F.expr("try_cast(trim(maturity_date) AS DATE)").alias("maturity_date"),
        F.expr("upper(trim(collateral_type))").alias("collateral_type"),
        F.expr("upper(trim(status))").alias("status"),
        F.expr("try_cast(trim(outstanding_principal) AS DECIMAL(18, 2))").alias("outstanding_principal"),
        F.expr("try_cast(trim(updated_at) AS TIMESTAMP)").alias("updated_at"),
        "_source_file",
        "_ingested_at",
    )


dp.create_streaming_table(name="loans", comment="Current state of each loan (SCD Type 1 on updated_at).")

dp.create_auto_cdc_flow(
    target="loans",
    source="loans_clean",
    keys=["loan_id"],
    sequence_by="updated_at",
    stored_as_scd_type=1,
)

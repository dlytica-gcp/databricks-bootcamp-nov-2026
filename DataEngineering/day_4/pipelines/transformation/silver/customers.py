from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE = f"{spark.conf.get('bronze_catalog', 'dev_bronze')}.{spark.conf.get('bronze_schema', 'banking')}"


@dp.temporary_view(name="customers_clean", comment="Trimmed, standardized and typed customer changes from bronze.")
@dp.expect_all_or_drop({
    "customer_id_not_null": "customer_id IS NOT NULL",
    "updated_at_not_null": "updated_at IS NOT NULL",
    "full_name_not_null": "full_name IS NOT NULL",
    "valid_customer_type": "customer_type IN ('INDIVIDUAL', 'BUSINESS')",
})
@dp.expect_all({
    "valid_kyc_status": "kyc_status IN ('VERIFIED', 'PENDING', 'EXPIRED')",
    "valid_email": "email IS NULL OR email RLIKE '^[^@\\\\s]+@[^@\\\\s]+\\\\.[^@\\\\s]+$'",
    "date_of_birth_present": "date_of_birth IS NOT NULL OR customer_type = 'BUSINESS'",
    "date_of_birth_not_future": "date_of_birth IS NULL OR date_of_birth <= current_date()",
    "onboarding_date_not_null": "onboarding_date IS NOT NULL",
})
def customers_clean():
    return spark.readStream.table(f"{BRONZE}.customers").select(
        F.expr("trim(customer_id)").alias("customer_id"),
        F.expr("initcap(trim(full_name))").alias("full_name"),
        F.expr("upper(trim(customer_type))").alias("customer_type"),
        F.expr("initcap(trim(gender))").alias("gender"),
        F.expr("try_cast(trim(date_of_birth) AS DATE)").alias("date_of_birth"),
        F.expr("trim(citizenship_no)").alias("citizenship_no"),
        F.expr("trim(pan_no)").alias("pan_no"),
        F.expr("regexp_replace(trim(mobile_no), '[^0-9+]', '')").alias("mobile_no"),
        F.expr("lower(trim(email))").alias("email"),
        F.expr("initcap(trim(province))").alias("province"),
        F.expr("initcap(trim(district))").alias("district"),
        F.expr("initcap(trim(city))").alias("city"),
        F.expr("trim(occupation)").alias("occupation"),
        F.expr("initcap(trim(customer_segment))").alias("customer_segment"),
        F.expr("upper(trim(kyc_status))").alias("kyc_status"),
        F.expr("try_cast(trim(onboarding_date) AS DATE)").alias("onboarding_date"),
        F.expr("try_cast(trim(updated_at) AS TIMESTAMP)").alias("updated_at"),
        "_source_file",
        "_ingested_at",
    )


dp.create_streaming_table(
    name="customers",
    comment="Customer history (SCD Type 2 on updated_at). Current rows have __END_AT IS NULL.",
)

dp.create_auto_cdc_flow(
    target="customers",
    source="customers_clean",
    keys=["customer_id"],
    sequence_by="updated_at",
    stored_as_scd_type=2,
    track_history_except_column_list=["_source_file", "_ingested_at"],
)

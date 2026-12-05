from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Bronze source location from pipeline configuration (bronze_catalog / bronze_schema).
BRONZE = f"{spark.conf.get('bronze_catalog')}.{spark.conf.get('bronze_schema')}"

# Silver customers: full history (SCD Type 2) per customer_id, sequenced by updated_at.
# Each change (KYC status, segment, contact details, address, ...) creates a new version
# with __START_AT / __END_AT validity columns (current version: __END_AT IS NULL).


@dp.temporary_view(name="customers_clean_v")
@dp.expect_all_or_drop({
    "customer_id_not_null": "customer_id IS NOT NULL",
    "full_name_not_null": "full_name IS NOT NULL AND full_name <> ''",
    "updated_at_not_null": "updated_at IS NOT NULL",
})
@dp.expect_all({
    "valid_customer_type": "customer_type IN ('INDIVIDUAL', 'BUSINESS')",
    "valid_kyc_status": "kyc_status IN ('VERIFIED', 'PENDING', 'EXPIRED', 'REJECTED')",
    "valid_email_format": "email IS NULL OR email RLIKE '^[^@ ]+@[^@ ]+\\\\.[^@ ]+$'",
    "mobile_no_not_null": "mobile_no IS NOT NULL",
    "no_rescued_data": "_rescued_data IS NULL",
})
def customers_clean_v():
    return (
        spark.readStream.option("skipChangeCommits", "true")
        .table(f"{BRONZE}.customers")
        .select(
            F.upper(F.trim("customer_id")).alias("customer_id"),
            F.trim("full_name").alias("full_name"),
            F.upper(F.trim("gender")).alias("gender"),
            "date_of_birth",
            F.trim("citizenship_no").alias("citizenship_no"),
            F.upper(F.trim("pan_no")).alias("pan_no"),
            F.regexp_replace(F.trim("mobile_no"), r"[\s-]", "").alias("mobile_no"),
            F.lower(F.trim("email")).alias("email"),
            "email_verified",
            F.trim("occupation").alias("occupation"),
            F.upper(F.trim("customer_type")).alias("customer_type"),
            F.upper(F.trim("customer_segment")).alias("customer_segment"),
            F.upper(F.trim("kyc_status")).alias("kyc_status"),
            "onboarding_date",
            F.initcap(F.trim("city")).alias("city"),
            F.initcap(F.trim("district")).alias("district"),
            F.trim("province").alias("province"),
            "updated_at",
            "ingested_at",
            "source_file",
            "_rescued_data",
        )
    )


dp.create_streaming_table(
    name="customers",
    comment="Silver customers - SCD Type 2 history per customer_id (changes tracked via __START_AT/__END_AT).",
)

dp.create_auto_cdc_flow(
    target="customers",
    source="customers_clean_v",
    keys=["customer_id"],
    sequence_by="updated_at",
    except_column_list=["_rescued_data"],
    stored_as_scd_type=2,
    # Only business attributes open a new version; audit-column changes do not.
    track_history_except_column_list=["ingested_at", "source_file", "updated_at"],
)

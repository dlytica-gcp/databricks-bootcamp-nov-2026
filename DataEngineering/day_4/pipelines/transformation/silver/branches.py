from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE = f"{spark.conf.get('bronze_catalog', 'dev_bronze')}.{spark.conf.get('bronze_schema', 'banking')}"


@dp.temporary_view(name="branches_clean", comment="Trimmed and typed branch changes from bronze.")
@dp.expect_all_or_drop({
    "branch_id_not_null": "branch_id IS NOT NULL",
    "updated_at_not_null": "updated_at IS NOT NULL",
    "branch_name_not_null": "branch_name IS NOT NULL",
})
@dp.expect_all({
    "opened_date_not_null": "opened_date IS NOT NULL",
    "opened_date_not_future": "opened_date <= current_date()",
})
def branches_clean():
    return spark.readStream.table(f"{BRONZE}.branches").select(
        F.expr("trim(branch_id)").alias("branch_id"),
        F.expr("trim(branch_name)").alias("branch_name"),
        F.expr("upper(trim(branch_type))").alias("branch_type"),
        F.expr("initcap(trim(province))").alias("province"),
        F.expr("initcap(trim(district))").alias("district"),
        F.expr("initcap(trim(city))").alias("city"),
        F.expr("try_cast(trim(opened_date) AS DATE)").alias("opened_date"),
        F.expr("upper(trim(status))").alias("status"),
        F.expr("try_cast(trim(updated_at) AS TIMESTAMP)").alias("updated_at"),
        "_source_file",
        "_ingested_at",
    )


dp.create_streaming_table(name="branches", comment="Current state of each branch (SCD Type 1 on updated_at).")

dp.create_auto_cdc_flow(
    target="branches",
    source="branches_clean",
    keys=["branch_id"],
    sequence_by="updated_at",
    stored_as_scd_type=1,
)

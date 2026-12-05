from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Bronze source location from pipeline configuration (bronze_catalog / bronze_schema).
BRONZE = f"{spark.conf.get('bronze_catalog')}.{spark.conf.get('bronze_schema')}"

# Silver branches: current state (SCD Type 1) per branch_id, latest by updated_at.


@dp.temporary_view(name="branches_clean_v")
@dp.expect_all_or_drop({
    "branch_id_not_null": "branch_id IS NOT NULL",
    "branch_name_not_null": "branch_name IS NOT NULL",
    "updated_at_not_null": "updated_at IS NOT NULL",
})
@dp.expect_all({
    "valid_status": "status IN ('ACTIVE', 'INACTIVE', 'CLOSED')",
    "no_rescued_data": "_rescued_data IS NULL",
})
def branches_clean_v():
    return (
        spark.readStream.option("skipChangeCommits", "true")
        .table(f"{BRONZE}.branches")
        .select(
            F.upper(F.trim("branch_id")).alias("branch_id"),
            F.trim("branch_name").alias("branch_name"),
            F.upper(F.trim("branch_type")).alias("branch_type"),
            F.initcap(F.trim("city")).alias("city"),
            F.initcap(F.trim("district")).alias("district"),
            F.trim("province").alias("province"),
            F.upper(F.trim("status")).alias("status"),
            "opened_date",
            "updated_at",
            "ingested_at",
            "source_file",
            "_rescued_data",
        )
    )


dp.create_streaming_table(
    name="branches",
    comment="Silver branches - current state per branch_id (SCD Type 1).",
)

dp.create_auto_cdc_flow(
    target="branches",
    source="branches_clean_v",
    keys=["branch_id"],
    sequence_by="updated_at",
    except_column_list=["_rescued_data"],
    stored_as_scd_type=1,
)

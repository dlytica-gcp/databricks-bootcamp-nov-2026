# Databricks notebook source
# MAGIC %md
# MAGIC # Volume → Bronze with Auto Loader (banking transactions)

# COMMAND ----------

import re, os
from pyspark.sql import functions as F

CATALOG, SCHEMA, VOLUME = "dev_prashantn", "bronze", "landing"
BASE = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/banking"

SRC        = f"{BASE}/transactions"
TARGET     = f"{CATALOG}.{SCHEMA}.transactions_autoloader"
CHECKPOINT = f"{BASE}/_autoloader/transactions/checkpoint"
SCHEMA_LOC = f"{BASE}/_autoloader/transactions/schema"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. What is in the volume?

# COMMAND ----------

display(dbutils.fs.ls(BASE))

# COMMAND ----------

display(dbutils.fs.ls(SRC))

# COMMAND ----------

# A first look at the raw CSV (read_files has no memory: it reads everything every time)
display(spark.sql(f"SELECT * FROM read_files('{SRC}', format => 'csv', header => true) LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The Auto Loader function

# COMMAND ----------

def snake(c):
    return c if c.startswith("_") else re.sub(r"[^0-9a-zA-Z]+", "_", c).strip("_").lower()

def load(src=SRC, target=TARGET, checkpoint=CHECKPOINT, schema_loc=SCHEMA_LOC, pattern="*.csv", clean_names=False):
    df = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "csv")
          .option("header", "true")
          .option("cloudFiles.schemaLocation", schema_loc)
          .option("cloudFiles.inferColumnTypes", "true")
          .option("cloudFiles.schemaHints", "txn_ts TIMESTAMP, amount DOUBLE")
          .option("pathGlobFilter", pattern)
          .load(src))
    if clean_names:
        df = df.toDF(*[snake(c) for c in df.columns])
    df = (df.withColumn("source_file", F.col("_metadata.file_path"))
            .withColumn("ingested_at", F.current_timestamp()))
    (df.writeStream
       .option("checkpointLocation", checkpoint)
       .option("mergeSchema", "true")
       .trigger(availableNow=True)
       .toTable(target)
       .awaitTermination())

def run_with_retry(fn, max_retries=3, **kwargs):
    for attempt in range(1, max_retries + 1):
        try:
            fn(**kwargs)
            print(f"Load finished (attempt {attempt})")
            return
        except Exception as e:
            if "UNKNOWN_FIELD_EXCEPTION" in str(e) or "UnknownFieldException" in str(e):
                print(f"New column found, schema updated, retrying (attempt {attempt})")
            else:
                raise
    raise RuntimeError("Still failing after retries")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. First load

# COMMAND ----------

run_with_retry(load)
print("rows in bronze:", spark.table(TARGET).count())
display(spark.table(TARGET).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Bad values are rescued, not lost
# MAGIC `amount` should be a number. Values like `1,25,000.00` (Nepali digit grouping) do not fit, so `amount` becomes NULL and the original text is kept in `_rescued_data`.

# COMMAND ----------

display(spark.sql(f"""
  SELECT txn_id, account_id, amount, _rescued_data, regexp_extract(source_file, '[^/]+$', 0) AS file
  FROM {TARGET} WHERE _rescued_data IS NOT NULL"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Run it again: nothing new loads

# COMMAND ----------

before = spark.table(TARGET).count()
run_with_retry(load)
print("before:", before, "| after:", spark.table(TARGET).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. A new file arrives (transactions_002.csv)

# COMMAND ----------

before = spark.table(TARGET).count()
run_with_retry(load)
after = spark.table(TARGET).count()
print("before:", before, "| after:", after, "| new rows:", after - before)
display(spark.sql(f"SELECT regexp_extract(source_file, '[^/]+$', 0) AS file, count(*) AS rows FROM {TARGET} GROUP BY 1 ORDER BY 1"))

# COMMAND ----------

# Bronze keeps everything, including the same txn_id sent twice
display(spark.sql(f"""
  SELECT txn_id, count(*) AS copies, collect_set(regexp_extract(source_file, '[^/]+$', 0)) AS files
  FROM {TARGET} GROUP BY txn_id HAVING count(*) > 1 ORDER BY txn_id LIMIT 20"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. The source adds a column (transactions_003.csv has `device_type`)

# COMMAND ----------

run_with_retry(load)
print(spark.table(TARGET).columns)
display(spark.sql(f"SELECT txn_id, channel, device_type FROM {TARGET} WHERE device_type IS NOT NULL LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Exceptional case: column names with spaces

# COMMAND ----------

EDGE = f"{BASE}/_edge_cases"
try:
    run_with_retry(load, src=EDGE, target=f"{CATALOG}.{SCHEMA}.transactions_edge1",
                   checkpoint=f"{BASE}/_autoloader/edge1/checkpoint", schema_loc=f"{BASE}/_autoloader/edge1/schema",
                   pattern="transactions_bad_header.csv")
except Exception as e:
    print("FAILED as expected:", str(e)[:300])

# COMMAND ----------

# The fix: rename columns to snake_case before writing
run_with_retry(load, src=EDGE, target=f"{CATALOG}.{SCHEMA}.transactions_edge1",
               checkpoint=f"{BASE}/_autoloader/edge1b/checkpoint", schema_loc=f"{BASE}/_autoloader/edge1b/schema",
               pattern="transactions_bad_header.csv", clean_names=True)
display(spark.table(f"{CATALOG}.{SCHEMA}.transactions_edge1"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Exceptional case: broken rows (too few fields, too many fields, bad date, text in amount)

# COMMAND ----------

run_with_retry(load, src=EDGE, target=f"{CATALOG}.{SCHEMA}.transactions_edge2",
               checkpoint=f"{BASE}/_autoloader/edge2/checkpoint", schema_loc=f"{BASE}/_autoloader/edge2/schema",
               pattern="transactions_malformed.csv")
display(spark.table(f"{CATALOG}.{SCHEMA}.transactions_edge2"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean-up (run after class)

# COMMAND ----------

# for t in ["transactions_autoloader", "transactions_edge1", "transactions_edge2"]:
#     spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{SCHEMA}.{t}")
# dbutils.fs.rm(f"{BASE}/_autoloader", True)

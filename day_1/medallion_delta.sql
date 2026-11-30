-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Medallion layers and Delta tables

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 1 · Bronze, silver, gold

-- COMMAND ----------

-- Bronze: raw data, exactly as it arrived
SELECT * FROM dev_prashantn.bronze.orders_bronze ORDER BY order_id, source_file;

-- COMMAND ----------

-- Quarantine: rows that failed our checks, with a reason
SELECT * FROM dev_prashantn.silver.orders_quarantine;

-- COMMAND ----------

-- Silver: clean data, one row per order
SELECT * FROM dev_prashantn.silver.orders_silver ORDER BY order_id;

-- COMMAND ----------

-- Gold: a business answer
SELECT * FROM dev_prashantn.gold.sales_by_channel;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Part 2 · Delta tables

-- COMMAND ----------

-- 1. Every change to a Delta table is a version in its log
DESCRIBE HISTORY dev_prashantn.bronze.orders_bronze;

-- COMMAND ----------

-- 2. Time travel: the table as it was at version 1
SELECT * FROM dev_prashantn.bronze.orders_bronze VERSION AS OF 1;

-- COMMAND ----------

-- A small practice table
DROP TABLE IF EXISTS dev_prashantn.default.demo_customers;

CREATE TABLE dev_prashantn.default.demo_customers (
  customer_id INT, full_name STRING, city STRING, segment STRING
) TBLPROPERTIES (delta.enableDeletionVectors = false);

-- COMMAND ----------

INSERT INTO dev_prashantn.default.demo_customers VALUES
  (1, 'Aarav Sharma', 'Kathmandu',  'Retail'),
  (2, 'Sita Gurung',  'Pokhara',    'SME'),
  (3, 'Bikash Thapa', 'Lalitpur',   'Retail'),
  (4, 'Anita Rai',    'Biratnagar', 'Corporate'),
  (5, 'Rohan Karki',  'Kathmandu',  'SME');

-- COMMAND ----------

-- file_id = which data file each row is stored in
SELECT *, substr(md5(_metadata.file_path), 1, 6) AS file_id
FROM dev_prashantn.default.demo_customers ORDER BY customer_id;

-- COMMAND ----------

-- 3. MERGE: update the rows that match, insert the rest
CREATE OR REPLACE TEMP VIEW demo_updates AS
SELECT * FROM VALUES
  (2, 'Sita Gurung',   'Kathmandu', 'Corporate'),
  (6, 'Maya Shrestha', 'Bhaktapur', 'Retail')
AS u(customer_id, full_name, city, segment);

-- COMMAND ----------

MERGE INTO dev_prashantn.default.demo_customers t
USING demo_updates s
ON t.customer_id = s.customer_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

SELECT *, substr(md5(_metadata.file_path), 1, 6) AS file_id
FROM dev_prashantn.default.demo_customers ORDER BY customer_id;

-- COMMAND ----------

-- A mistake: delete with no WHERE
DELETE FROM dev_prashantn.default.demo_customers;

-- COMMAND ----------

SELECT count(*) AS rows_left FROM dev_prashantn.default.demo_customers;

-- COMMAND ----------

DESCRIBE HISTORY dev_prashantn.default.demo_customers;

-- COMMAND ----------

-- 4. Look at the table before the mistake (version 2), then restore it
SELECT * FROM dev_prashantn.default.demo_customers VERSION AS OF 2 ORDER BY customer_id;

-- COMMAND ----------

RESTORE TABLE dev_prashantn.default.demo_customers TO VERSION AS OF 2;

-- COMMAND ----------

SELECT * FROM dev_prashantn.default.demo_customers ORDER BY customer_id;

-- COMMAND ----------

DESCRIBE HISTORY dev_prashantn.default.demo_customers;

-- COMMAND ----------

-- 5. Housekeeping: compact small files; list (not delete) old files
OPTIMIZE dev_prashantn.default.demo_customers;

-- COMMAND ----------

VACUUM dev_prashantn.default.demo_customers DRY RUN;

-- COMMAND ----------


-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Banking bronze layer · Spark Declarative Pipeline (SDP / Lakeflow)

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE customers (
  CONSTRAINT customer_id_present EXPECT (customer_id IS NOT NULL),
  CONSTRAINT no_rescued_data     EXPECT (_rescued_data IS NULL)
)
COMMENT 'Raw customer files (new customers and changes)'
AS SELECT *, _metadata.file_path AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/dev_prashantn/bronze/landing/banking/customers/',
  format => 'csv', header => true,
  schemaHints => 'customer_id STRING, pan_no STRING, citizenship_no STRING, mobile_no STRING, date_of_birth DATE, onboarding_date DATE, updated_at TIMESTAMP');

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE branches (
  CONSTRAINT branch_id_present EXPECT (branch_id IS NOT NULL),
  CONSTRAINT no_rescued_data   EXPECT (_rescued_data IS NULL)
)
COMMENT 'Raw branch list'
AS SELECT *, _metadata.file_path AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/dev_prashantn/bronze/landing/banking/branches/',
  format => 'csv', header => true,
  schemaHints => 'opened_date DATE, updated_at TIMESTAMP');

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE products (
  CONSTRAINT product_id_present EXPECT (product_id IS NOT NULL),
  CONSTRAINT no_rescued_data    EXPECT (_rescued_data IS NULL)
)
COMMENT 'Raw product list (rate changes arrive as new rows)'
AS SELECT *, _metadata.file_path AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/dev_prashantn/bronze/landing/banking/products/',
  format => 'csv', header => true,
  schemaHints => 'interest_rate DOUBLE, min_balance DOUBLE, launch_date DATE, updated_at TIMESTAMP');

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE accounts (
  CONSTRAINT account_id_present EXPECT (account_id IS NOT NULL),
  CONSTRAINT branch_present     EXPECT (branch_id IS NOT NULL),
  CONSTRAINT no_rescued_data    EXPECT (_rescued_data IS NULL)
)
COMMENT 'Raw account files (new accounts and status changes)'
AS SELECT *, _metadata.file_path AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/dev_prashantn/bronze/landing/banking/accounts/',
  format => 'csv', header => true,
  schemaHints => 'account_number STRING, open_date DATE, current_balance DOUBLE, updated_at TIMESTAMP');

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE transactions (
  CONSTRAINT txn_id_present   EXPECT (txn_id IS NOT NULL),
  CONSTRAINT amount_parsed    EXPECT (amount IS NOT NULL),
  CONSTRAINT no_rescued_data  EXPECT (_rescued_data IS NULL)
)
COMMENT 'Raw transactions, exactly as received (duplicates, late and bad rows included)'
AS SELECT *, _metadata.file_path AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/dev_prashantn/bronze/landing/banking/transactions/',
  format => 'csv', header => true,
  schemaHints => 'txn_ts TIMESTAMP, amount DOUBLE');

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE loans (
  CONSTRAINT loan_id_present EXPECT (loan_id IS NOT NULL),
  CONSTRAINT no_rescued_data EXPECT (_rescued_data IS NULL)
)
COMMENT 'Raw loan files (new loans and balance/status updates)'
AS SELECT *, _metadata.file_path AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/dev_prashantn/bronze/landing/banking/loans/',
  format => 'csv', header => true,
  schemaHints => 'sanctioned_amount DOUBLE, interest_rate DOUBLE, tenure_months INT, disbursement_date DATE, maturity_date DATE, outstanding_principal DOUBLE, updated_at TIMESTAMP');

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE loan_repayments (
  CONSTRAINT repayment_id_present EXPECT (repayment_id IS NOT NULL),
  CONSTRAINT no_rescued_data      EXPECT (_rescued_data IS NULL)
)
COMMENT 'Raw loan installments (EMI schedule and payments)'
AS SELECT *, _metadata.file_path AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/dev_prashantn/bronze/landing/banking/loan_repayments/',
  format => 'csv', header => true,
  schemaHints => 'installment_no INT, due_date DATE, paid_date DATE, emi_amount DOUBLE, principal_paid DOUBLE, interest_paid DOUBLE, penalty_paid DOUBLE, updated_at TIMESTAMP');

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE exchange_rates (
  CONSTRAINT rate_date_present EXPECT (rate_date IS NOT NULL),
  CONSTRAINT no_rescued_data   EXPECT (_rescued_data IS NULL)
)
COMMENT 'Daily Nepal Rastra Bank style exchange rates (note the unit: INR per 100, JPY per 10)'
AS SELECT *, _metadata.file_path AS source_file, current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/dev_prashantn/bronze/landing/banking/exchange_rates/',
  format => 'csv', header => true,
  schemaHints => 'rate_date DATE, unit INT, buy_rate DOUBLE, sell_rate DOUBLE');

-- COMMAND ----------

-- A small health check on bronze: rows, files and rescued rows per table
CREATE OR REFRESH MATERIALIZED VIEW bronze_load_summary AS
SELECT 'customers' AS table_name, count(*) AS total_rows, count(DISTINCT source_file) AS files, count_if(_rescued_data IS NOT NULL) AS rescued_rows FROM customers
UNION ALL SELECT 'branches',        count(*), count(DISTINCT source_file), count_if(_rescued_data IS NOT NULL) FROM branches
UNION ALL SELECT 'products',        count(*), count(DISTINCT source_file), count_if(_rescued_data IS NOT NULL) FROM products
UNION ALL SELECT 'accounts',        count(*), count(DISTINCT source_file), count_if(_rescued_data IS NOT NULL) FROM accounts
UNION ALL SELECT 'transactions',    count(*), count(DISTINCT source_file), count_if(_rescued_data IS NOT NULL) FROM transactions
UNION ALL SELECT 'loans',           count(*), count(DISTINCT source_file), count_if(_rescued_data IS NOT NULL) FROM loans
UNION ALL SELECT 'loan_repayments', count(*), count(DISTINCT source_file), count_if(_rescued_data IS NOT NULL) FROM loan_repayments
UNION ALL SELECT 'exchange_rates',  count(*), count(DISTINCT source_file), count_if(_rescued_data IS NOT NULL) FROM exchange_rates;

-- COMMAND ----------

-- Bronze keeps duplicates. This view shows which transaction ids arrived more than once (silver will deduplicate)
CREATE OR REFRESH MATERIALIZED VIEW bronze_duplicate_transactions AS
SELECT txn_id, count(*) AS copies, collect_set(source_file) AS files
FROM transactions
GROUP BY txn_id
HAVING count(*) > 1;

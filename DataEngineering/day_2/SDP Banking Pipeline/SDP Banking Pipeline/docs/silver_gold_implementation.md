# Banking Pipeline – Silver & Gold Implementation

This document explains how the **Banking Bronze to Silver Pipeline** (Lakeflow Spark Declarative Pipeline, PySpark) builds the silver and gold layers, and the core logic behind each table.

| Item | Value |
| --- | --- |
| Pipeline | Banking Bronze to Silver Pipeline (`45b4a83d-d409-4eaa-87f6-87de2811c00e`) |
| Compute | Serverless, triggered mode |
| Source (bronze) | `dev_bronze.banking` |
| Silver target | `dev_silver.banking` (pipeline default catalog/schema) |
| Gold target | `dev_gold.banking` (fully qualified dataset names) |
| Code layout | `transformations/silver/<table>.py`, `transformations/gold/<table>.py` – one dataset per file |

### Pipeline parameters

Catalog and schema names are not hard-coded. They come from the pipeline `configuration` and are read in code with `spark.conf.get(...)`:

| Parameter | Current value | Used for |
| --- | --- | --- |
| `bronze_catalog` / `bronze_schema` | `dev_bronze` / `banking` | `BRONZE` prefix for silver source reads |
| `gold_catalog` / `gold_schema` | `dev_gold` / `banking` | `GOLD` prefix for gold dataset names and gold-to-gold reads |
| Pipeline `catalog` / `schema` settings | `dev_silver` / `banking` | Default publish target for silver tables (read in code by dataset name only) |

To promote to another environment (e.g. `prod_*`), change these values in the pipeline settings; no code changes are needed.

---

## 1. Architecture overview

```
dev_bronze.banking (streaming tables, raw as received)
        │  spark.readStream (skipChangeCommits)
        ▼
<table>_clean_v   temporary views: cleanse + standardize + expectations (not persisted)
        │  Auto CDC (create_auto_cdc_flow)
        ▼
dev_silver.banking (streaming tables: SCD Type 1 / SCD Type 2)
        │  spark.read (batch)
        ▼
dev_gold.banking (materialized views: facts, summaries, reports)
```

### Bronze tables in scope

`accounts`, `branches`, `customers`, `exchange_rates`, `loan_repayments`, `loans`, `products`, `transactions`.

**Excluded:** `bronze_duplicate_transactions`, `bronze_load_summary` (bronze-level monitoring views), plus internal `__materialization_*` and `event_log_*` tables.

---

## 2. Silver layer

### 2.1 Common pattern (every silver file)

Each silver table is built with the same three steps:

1. **Streaming read from bronze** – `spark.readStream.option("skipChangeCommits", "true").table("dev_bronze.banking.<table>")`. Bronze is append-only file ingestion, so each new row is processed exactly once using the stream checkpoint.
2. **Temporary view `<table>_clean_v`** – cleanses and standardizes columns, and attaches data quality expectations. It is pipeline-private and stores no data.
3. **Auto CDC flow** – `dp.create_streaming_table(...)` + `dp.create_auto_cdc_flow(...)` upserts the cleaned rows into the silver table by business key.

**Why a temporary view?** `create_auto_cdc_flow` only accepts a source *name*; it cannot hold transformations or expectations. The view is where cleansing and row-level validation happen, so only valid rows reach the merge. The `_v` suffix is a naming convention to distinguish it from the target table.

**Why `readStream` instead of `read`?** Auto CDC requires a streaming source, streaming guarantees incremental (exactly-once) processing of append-only bronze, and SCD Type 2 history accumulates naturally as change events arrive.

**Standardization rules applied**

- IDs and codes: `upper(trim(...))` (e.g. `customer_id`, `currency`, `status`, `dr_cr`).
- Free text: `trim(...)` (names, narration, collateral type).
- Locations: `initcap(trim(...))` for `city` / `district`.
- Email lower-cased; mobile numbers stripped of spaces and dashes.
- Audit columns `ingested_at` and `source_file` are kept; `_rescued_data` is used for checks and then excluded via `except_column_list`.

**Expectation levels**

- `expect_all_or_drop` – hard rules (null keys, invalid amounts, etc.). Failing rows never reach silver.
- `expect_all` – soft rules (valid status lists, optional fields, `_rescued_data IS NULL`). Violations are logged in the event log, rows are kept.

### 2.2 SCD strategy per table

| Silver table | Key | Sequence by | SCD type | Purpose |
| --- | --- | --- | --- | --- |
| `accounts` | `account_id` | `updated_at` | 1 | Latest account state (status changes overwrite) |
| `branches` | `branch_id` | `updated_at` | 1 | Latest branch state |
| `customers` | `customer_id` | `updated_at` | **2** | Full history of customer changes |
| `loans` | `loan_id` | `updated_at` | 1 | Latest balance / status per loan |
| `loan_repayments` | `repayment_id` | `updated_at` | 1 | Latest state per installment |
| `products` | `product_id` | `updated_at` | **2** | Interest-rate history |
| `exchange_rates` | `currency_code`, `rate_date` | `struct(ingested_at, source_file)` | 1 | De-duplicate re-sent daily rates |
| `transactions` | `txn_id` | `struct(ingested_at, source_file)` | 1 | De-duplicate transactions |

**SCD Type 1** keeps one row per key; a newer `sequence_by` value overwrites older ones. Because ordering is by the sequence column (not arrival order), late or out-of-order records are applied correctly.

**SCD Type 2** (`customers`, `products`) keeps every version with `__START_AT` / `__END_AT` validity columns:

- Current version: `__END_AT IS NULL`.
- Point-in-time lookup: `__START_AT <= t AND (__END_AT > t OR __END_AT IS NULL)`.
- `track_history_except_column_list = [ingested_at, source_file, updated_at]` – only business attribute changes open a new version.

> Note: changing an existing table between SCD types requires a full refresh of that table (this was done once for `customers` when it moved from Type 1 to Type 2).

### 2.3 Table-specific logic

**transactions** (`transformations/silver/transactions.py`)

- Bronze contains duplicates, late rows and bad rows.
- Amount recovery: when bronze failed to parse `amount` (e.g. `"1,25,000.00"` landed in `_rescued_data`), the value is recovered with `try_cast(regexp_replace(get_json_object(_rescued_data,'$.amount'), ',', '') AS DOUBLE)`. Unparseable values like `"N/A"` stay null and are dropped.
- Status normalization: `Success`, ` SUCCESS`, `success` → `SUCCESS`.
- Derived column `txn_date = to_date(txn_ts)`; table clustered by `txn_date`.
- Drop rules: `txn_id`, `account_id`, `txn_ts` not null; `amount > 0`; `dr_cr IN ('DR','CR')`.
- De-duplication: Auto CDC keyed on `txn_id` – exact duplicates from re-sent files collapse to one row without needing a watermark.

**exchange_rates**

- Rates are quoted per `unit` (INR per 100, JPY per 10, others per 1).
- Normalized columns: `buy_rate_per_unit`, `sell_rate_per_unit`, `mid_rate_per_unit = (buy + sell) / (2 * unit)`; quoted values kept as `buy_rate_quoted` / `sell_rate_quoted`.
- Drop rules: positive `unit`, `buy_rate`, `sell_rate`; soft rule `sell_rate >= buy_rate`.

**customers** – SCD Type 2; drop rules on `customer_id`, `full_name`, `updated_at`; soft checks on customer type, KYC status, email format, mobile number.

**accounts** – drop rules on `account_id`, `customer_id`, `product_id`, `updated_at`; soft checks on `branch_id` (3 bronze rows have none), status list, non-negative balance.

**loans** – drop rules on keys and `sanctioned_amount > 0`; soft checks on interest rate range, tenure, `outstanding <= sanctioned`, maturity after disbursement, status list.

**loan_repayments** – drop rules on keys and `installment_no > 0`; soft checks on non-negative amounts and status list (`PAID`, `LATE`, `PARTIAL`, `MISSED`, `DUE`).

**products** – SCD Type 2 to track rate changes (e.g. PRD001 3.5 → 3.25, PRD005 7.0 → 6.75 on 2026-11-20).

**branches** – simple SCD Type 1 with key/name checks.

### 2.4 Silver validation results (initial load)

| Table | Bronze distinct keys | Silver rows |
| --- | --- | --- |
| accounts | 326 | 326 |
| customers | 223 | 238 versions (223 current) |
| loans | 65 | 65 |
| branches | 26 | 26 |
| loan_repayments | 1,258 | 1,258 |
| products | 12 | 14 versions (12 current) |
| exchange_rates | 336 rows | 336 |
| transactions | 3,888 (3,908 rows) | 3,884 |

Transactions: 20 duplicate rows removed, 3 comma-formatted amounts recovered, 4 `N/A` amounts dropped.

---

## 3. Gold layer

### 3.1 Common pattern

- Every gold table is a **materialized view** (`@dp.materialized_view`) reading silver with `spark.read.table(...)` (batch).
- Published with fully qualified names, e.g. `name="dev_gold.banking.account_summary"`, while silver is read by dataset name (`"accounts"`), so the pipeline tracks dependencies.
- On serverless, MVs refresh incrementally when the query allows it and fall back to full recompute otherwise.
- SCD Type 2 dimensions are joined on their current version (`__END_AT IS NULL`).
- Monetary sums are cast to `DECIMAL(18,2)` for exact totals.
- Data issues are **flagged, not dropped**, so totals remain auditable.

### 3.2 Dependency graph

```
silver: transactions, exchange_rates, accounts, customers, products, branches
            └─► fact_transactions_npr ─► daily_transaction_summary
                         │
silver: accounts ────────┴─► account_summary ─► customer_360
                                      ├────────► branch_performance
                                      └────────► product_summary
silver: loans, products, branches ─► loan_portfolio_summary
silver: loans, loan_repayments ─► loan_repayment_performance (+ customer_360)
```

### 3.3 FX conversion logic

- NPR amounts use rate `1.0`.
- Non-NPR transactions use the **as-of mid rate**: join `exchange_rates` on `currency_code = currency AND rate_date <= txn_date`, then `max_by(mid_rate_per_unit, rate_date)` per `txn_id`. Transactions after the last published rate (2026-11-25) use the most recent available rate; `fx_rate_date` records which rate was used.
- Account balances in foreign currency (USD accounts) use the **latest** mid rate per currency.

### 3.4 Gold tables

| Table | Grain | Core logic |
| --- | --- | --- |
| `fact_transactions_npr` | 1 row per transaction (all statuses) | NPR conversion, `signed_amount_npr` (+CR / −DR), `is_success`, account / customer / product / branch attributes, flags `is_unknown_account` (account missing in silver) and `is_future_dated` (`txn_ts > ingested_at`) |
| `daily_transaction_summary` | `txn_date` × `txn_type` × `channel` × `dr_cr` | `txn_count`, `success_count`, `failed_count`, `failure_rate`, `success_amount_npr`, `avg_success_amount_npr`, `unique_accounts` |
| `account_summary` | 1 row per account | Balance in account currency and NPR, `is_dormant`, successful-txn count, total credit / debit / net flow (NPR), first and last txn dates |
| `customer_360` | 1 row per current customer | Profile (no citizenship / PAN numbers), account counts by status, deposit balance (NPR), loans (total / open / overdue, sanctioned, outstanding), `net_position_npr = deposits − outstanding`, late / partial / missed installments |
| `branch_performance` | 1 row per branch | Accounts, unique customers, deposits (NPR), loan book, overdue outstanding, `loan_to_deposit_ratio`, successful txn volume (credit / debit) |
| `loan_portfolio_summary` | product × loan status × branch | Loan and borrower counts, sanctioned / outstanding, simple and outstanding-weighted interest rate, average tenure, `outstanding_ratio` |
| `loan_repayment_performance` | 1 row per loan | Installments by status, `on_time_rate = paid_on_time / installments_due`, principal / interest / penalty collected, `arrears_npr = max(EMI due − (principal + interest paid), 0)` |
| `product_summary` | 1 row per product (current version) | Current vs original interest rate, `rate_change_count`, deposit accounts and balances, loan count / sanctioned / outstanding |

### 3.5 Business rules and definitions

- **Transaction volume** counts `SUCCESS` transactions only; `FAILED` ones are included in counts and failure rate.
- **Dormant account**: `account_status = 'DORMANT'`.
- **Open loan**: status `ACTIVE` or `OVERDUE`.
- **Arrears** exclude penalties and are floored at 0.
- **Branch attribution** for transactions uses the account's home branch.

### 3.6 Gold validation and reconciliation

| Check | Result |
| --- | --- |
| Grain uniqueness (fact, account, customer, branch, loan, product tables) | 1 row per key in all |
| Non-NPR transactions without an FX rate | 0 of 199 |
| Loans outstanding: silver vs portfolio / customer_360 / branch / product | All NPR 244,491,447.04 |
| Deposits: account_summary vs customer_360 vs product_summary | All NPR 261,599,310.33 |
| Success volume: fact vs daily summary | Both NPR 384,241,949.92 |

Expected, explained differences:

- `account_summary` transaction volume is NPR 60,640.08 lower than the fact – transactions on unknown account `A999999` (9 txns).
- `branch_performance` volume is NPR 516,843.98 lower – unknown-account transactions plus accounts without a branch.
- Branch deposits are NPR 30,140.32 lower than total deposits – 3 accounts have no `branch_id`.

---

## 4. Known data quality findings

| Finding | Where | Handling |
| --- | --- | --- |
| 20 duplicate transaction rows (re-sent across source files) | bronze `transactions` | Collapsed by Auto CDC on `txn_id` |
| Inconsistent status casing / spaces | bronze `transactions` | `upper(trim(status))` |
| Comma-formatted / `N/A` amounts in `_rescued_data` | bronze `transactions` | Recovered when numeric, otherwise dropped |
| 3 future-dated transactions (T1000821–T1000823) | silver / gold | Flagged `is_future_dated` |
| 9 transactions on unknown account `A999999` | silver / gold | Flagged `is_unknown_account` |
| 3 accounts without `branch_id` | silver `accounts` | Soft expectation; excluded from branch attribution |
| Exchange rates end 2026-11-25 | silver `exchange_rates` | As-of rate fallback |

---

## 5. Operations

- **Regular run:** a normal (non-full-refresh) update processes only new bronze rows for silver; gold MVs refresh incrementally where possible.
- **Full refresh:** needed only for structural changes such as switching SCD type; refresh only the affected table.
- **Data quality monitoring:** expectation pass/fail metrics are in the pipeline UI and the event log table `dev_silver.banking.event_log_45b4a83d_d409_4eaa_87f6_87de2811c00e`.
- **Adding a table:** add a new file under `transformations/silver` or `transformations/gold` following the patterns above; the pipeline glob (`transformations/**`) picks it up automatically.

> This `docs/` folder is outside `transformations/`, so it is not part of the pipeline source.

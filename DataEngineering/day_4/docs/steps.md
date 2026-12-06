## Genie code steps

Write all generated scripts in databricks-bootcamp-nov-2026/DataEngineering/day_4/pipelines

1. Transfer the test data from data folder to data catalog banking schema, create the catalog and schema if not exists, full volume path Volumes/data/landing/banking/ - script name can be ingestion-pipeline

2. Create a dev_bronze catalog and banking schema if not exists, if any tables present drop all of them and then create a tables reading from volume mentioned above and use declarative pipelines in pyspark and add necessary data quality expectation as well. Store all generated script in pipelines/transformation/bronze/. 

3. Create a dev_silver catalog and banking schema if not exists, if any tables present drop all of them and then create a tables reading from associated bronze tables and use necessary filter and pre-processing as well as minor transformation as needed and use declarative pipelines in pyspark and add necessary data quality expectation as well. Store script in pipelines/transformation/silver/.

4. Create a dev_gold catalog and banking schema if not exists, if any tables present drop all of them and then create a tables reading from associated silver/gold tables. Create necessary reports like account_summary, branch_performance, customer_360, daily_transaction_summary, product_summary(implement scd type2) and use declarative pipelines in pyspark and add necessary data quality business expectation as well. Store script in pipelines/transformation/gold/.
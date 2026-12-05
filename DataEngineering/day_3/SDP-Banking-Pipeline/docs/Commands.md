## Install Databricks CLI in windows


```
winget install Databricks.DatabricksCLI

```

## Authenticate Your Workspace

```
databricks auth login --host https://<your-workspace-url>

```

## Pipelines

1. Initialize the pipeline

```
databricks pipelines init
```

2. Check bundle config (variables resolve, YAML is valid)
```
databricks bundle validate
```

3. Deploy the latest definition (required before any run)
```
databricks bundle deploy --profile DEFAULT -t test --select pipelines.sdp_banking_silver_pipleine_etl
```

4. Dry run: parses code and builds the dataset graph, no data processed

```
databricks bundle run --profile DEFAULT sdp_banking_bronze_pipleine_etl -t test --validate-only

```

5. Actual run: only after the dry run passes

```
databricks bundle run --profile DEFAULT sdp_banking_bronze_pipeline_etl -t test
databricks bundle run --profile DEFAULT sdp_banking_silver_pipeline_etl -t test
databricks bundle run --profile DEFAULT sdp_banking_gold_pipeline_etl -t test


databricks bundle run sdp_banking_bronze_pipeline_etl -t test -p DEFAULT --full-refresh-all
```

## Jobs

1. Initialize the bundle
```
databricks bundle init
```

2. Validate the bundle
```
databricks bundle validate -t dev -p DEFAULT
```

3. Deploy the job
```
databricks bundle deploy -t dev -p DEFAULT
```

4. Run the job
```
databricks bundle run goldstar_etl_job -t dev -p DEFAULT
```

5. Run only specific tasks
```
databricks bundle run goldstar_etl_job -t dev -p DEFAULT --only notebook_task
```

```
databricks bundle run banking_etl_job -t test -p DEFAULT
databricks bundle run banking_etl_job -t dev -p dev
databricks bundle run banking_etl_job -t prod -p prod


```
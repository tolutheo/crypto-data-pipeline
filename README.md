# BTC Data Pipeline

A serverless data pipeline that ingests daily Bitcoin market data from the [CoinGecko API](https://www.coingecko.com/en/api), stores raw JSON in S3, transforms it with Apache Spark (AWS Glue), loads it into Redshift Serverless, and serves it to a dashboard.

```
EventBridge → Step Functions → [ Lambda (ingest) → Glue/Spark (transform) ] → S3 + Redshift → Dashboard
```

## Architecture

```
┌──────────────┐     ┌────────────────────────────────────────────┐
│ EventBridge  │────▶│            Step Functions                  │
│ (daily cron) │     │                                            │
└──────────────┘     │  ┌──────────┐     ┌────────────────────┐  │
                     │  │  Lambda  │────▶│   Glue / Spark     │  │
                     │  │ (ingest) │     │  (transform.py)    │  │
                     │  └──────────┘     └──────┬─────────┬───┘  │
                     │                          │         │      │
                     └──────────────────────────┼─────────┼──────┘
                                                │         │
                                      ┌─────────▼──┐  ┌──▼───────────┐
                                      │ S3 Parquet │  │   Redshift   │
                                      │ (data lake)│  │  Serverless  │
                                      └────────────┘  └───┬──────────┘
                                                          │
                                                    ┌─────▼─────┐
                                                    │ Dashboard │
                                                    │ (Grafana/ │
                                                    │ QuickSight)│
                                                    └───────────┘
```

### Pipeline Flow

1. **EventBridge** triggers the Step Functions state machine on a daily cron schedule
2. **Step Functions** orchestrates the pipeline with error handling:
   - **IngestStep** — Lambda fetches BTC data from CoinGecko and writes raw JSON to S3
   - **TransformStep** — Glue/Spark reads raw JSON, flattens nested arrays, writes Parquet to S3, and loads into Redshift
   - On failure, the pipeline transitions to a `PipelineFailed` state with error details
3. **Redshift tables and views** are auto-created on deploy via a Lambda-backed CloudFormation custom resource (no manual DDL needed)

### VPC Networking

- Glue workers run inside the same VPC as Redshift via a Glue Network Connection
- An S3 Gateway Endpoint allows Glue workers to reach S3 without NAT
- A dedicated security group allows Glue → Redshift traffic on port 5439

## What Gets Collected

The pipeline fetches two datasets from CoinGecko daily:

**Market Chart** — Time-series data (~289 data points per day at 5-min intervals):
- BTC price in USD
- Market capitalization
- 24h trading volume

**Coin Detail** — Rich snapshot:
- Current price, 24h high/low, all-time high/low
- Circulating/total/max supply
- Price change percentages (24h, 7d, 30d)
- GitHub developer activity (stars, forks, commits, PRs)
- Community sentiment and social metrics
- Top 100 exchange tickers with live prices

## Why Spark?

A pandas script could handle this volume today, but Spark earns its place here for several reasons:

1. **Semi-structured data** — CoinGecko returns nested JSON arrays. Spark's `explode()` and schema inference handle this declaratively across partitions.
2. **Scalability** — Add more coins or backfill years of history and Spark distributes the work across a Glue cluster with zero code changes.
3. **Partitioned Parquet** — Spark writes date-partitioned Parquet natively, the optimal format for both Redshift COPY and Athena queries.
4. **Reprocessing** — If transformation logic changes, Spark reprocesses the entire data lake in parallel.
5. **Ecosystem fit** — Native integration with S3, Redshift (via spark-redshift connector), and orchestration tools.

## Project Structure

```
btc-pipeline/
├── infra/                      # CDK infrastructure
│   ├── app.py                  # CDK app entry point
│   ├── stack.py                # All AWS resources
│   ├── cdk.json.example        # Config template (copy to cdk.json)
│   ├── redshift_init/
│   │   └── handler.py          # Custom resource: auto-creates Redshift tables on deploy
│   └── requirements.txt        # CDK Python dependencies
├── lambda/                     # Ingestion Lambda
│   ├── handler.py              # Lambda handler (CoinGecko → S3)
│   └── requirements.txt        # Lambda dependencies
├── transform.py                # PySpark job (S3 JSON → Parquet + Redshift)
├── config.py                   # Local dev config (not used in AWS)
├── ingest.py                   # Standalone ingestion script (local dev)
├── airflow_dag.py              # Alternative Airflow DAG (if not using Step Functions)
├── redshift_ddl.sql            # Reference DDL (auto-applied by custom resource on deploy)
└── requirements.txt            # Local dev dependencies
```

## Prerequisites

- AWS account with CLI configured (`aws configure`)
- Python 3.12+
- Node.js 20+ (for CDK CLI)
- AWS CDK CLI: `npm install -g aws-cdk`

## Deployment

### 1. Clone and install CDK dependencies

```bash
cd btc-pipeline/infra
pip install -r requirements.txt
```

### 2. Configure

Copy the example config and fill in your values:

```bash
cp cdk.json.example cdk.json
```

Edit `cdk.json` and set these required values:

| Parameter | Description |
|-----------|-------------|
| `vpcId` | VPC ID where Redshift will run |
| `subnetId` | Subnet ID within that VPC |
| `subnetAz` | Availability zone of the subnet (e.g. `us-east-1a`) |
| `redshiftSecurityGroupId` | Security group ID attached to Redshift |
| `redshiftAdminPassword` | Redshift admin password |

Optional parameters have sensible defaults (see `cdk.json.example`).

### 3. Bundle Lambda dependencies

```bash
cd ../lambda
pip install -r requirements.txt -t .
cd ../infra
```

### 4. Bootstrap and deploy

```bash
cdk bootstrap
cdk deploy
```

Redshift tables (`btc_daily`) and views (`v_btc_daily_summary`) are created automatically on deploy — no manual DDL step needed.

## Usage

### Trigger the full pipeline

```bash
aws stepfunctions start-execution \
  --state-machine-arn <StateMachineArn from stack outputs>
```

### Test ingestion only

```bash
aws lambda invoke --function-name <IngestFunctionName from outputs> /tmp/response.json
cat /tmp/response.json
```

### Test Spark transform only

```bash
aws glue start-job-run --job-name btc-pipeline-transform
```

### Check Glue job status

```bash
aws glue get-job-run \
  --job-name btc-pipeline-transform \
  --run-id <job-run-id> \
  --query 'JobRun.{Status:JobRunState,Duration:ExecutionTime,Error:ErrorMessage}'
```

### Query Redshift

```bash
aws redshift-data execute-statement \
  --workgroup-name btc-pipeline-wg \
  --database btcdb \
  --sql "SELECT * FROM v_btc_daily_summary LIMIT 10"
```

### Verify data in S3

```bash
# Raw JSON
aws s3 ls s3://<BucketName>/raw/btc/ --recursive

# Transformed Parquet
aws s3 ls s3://<BucketName>/transformed/btc/ --recursive
```

## Dashboard

Connect Grafana, QuickSight, or Metabase to Redshift using the workgroup endpoint. The `v_btc_daily_summary` view provides pre-aggregated daily data:

- Average, high, low price
- Market cap
- Total volume
- Daily price range

## Configuration Reference

All values in `cdk.json` context:

| Key | Required | Default | Description |
|-----|----------|---------|-------------|
| `vpcId` | Yes | — | VPC for Glue/Redshift networking |
| `subnetId` | Yes | — | Subnet to place Glue workers in |
| `subnetAz` | Yes | — | AZ of the subnet |
| `redshiftSecurityGroupId` | Yes | — | SG attached to Redshift |
| `redshiftAdminPassword` | Yes | — | Redshift admin password |
| `redshiftDb` | No | `btcdb` | Redshift database name |
| `redshiftAdminUser` | No | `admin` | Redshift admin username |
| `redshiftNamespace` | No | `btc-pipeline-ns` | Redshift Serverless namespace |
| `redshiftWorkgroup` | No | `btc-pipeline-wg` | Redshift Serverless workgroup |
| `redshiftBaseCapacity` | No | `8` | Redshift RPUs (min serverless) |
| `rawExpiryDays` | No | `90` | Days before raw S3 data expires |
| `glueWorkerCount` | No | `2` | Number of Glue Spark workers |
| `scheduleHour` | No | `1` | UTC hour for daily ingestion |
| `scheduleMinute` | No | `0` | Minute for daily ingestion |

## Cleanup

```bash
cd infra
cdk destroy
```

## License

MIT

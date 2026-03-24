"""Centralized configuration for the BTC data pipeline."""

# --- CoinGecko API ---
COINGECKO_BASE_URL = "https://api.coingecko.com/api/v3"
# Daily market chart for last 30 days (auto-daily granularity when days > 1)
BTC_MARKET_CHART_URL = f"{COINGECKO_BASE_URL}/coins/bitcoin/market_chart"
BTC_DETAIL_URL = f"{COINGECKO_BASE_URL}/coins/bitcoin"

# --- AWS S3 ---
S3_BUCKET = "your-btc-pipeline-bucket"
S3_RAW_PREFIX = "raw/btc"
S3_TRANSFORMED_PREFIX = "transformed/btc"

# --- Redshift ---
REDSHIFT_HOST = "your-cluster.xxxx.region.redshift.amazonaws.com"
REDSHIFT_PORT = 5439
REDSHIFT_DB = "btcdb"
REDSHIFT_USER = "pipeline_user"
REDSHIFT_PASSWORD = "CHANGE_ME"  # Use Secrets Manager in production
REDSHIFT_SCHEMA = "public"
REDSHIFT_TABLE = "btc_daily"
REDSHIFT_IAM_ROLE = "arn:aws:iam::123456789012:role/RedshiftS3ReadRole"

# Spark-Redshift connector temp dir (for staging data through S3)
REDSHIFT_TEMP_S3 = f"s3a://{S3_BUCKET}/redshift-temp/"

# --- Spark ---
SPARK_APP_NAME = "btc-pipeline-transform"

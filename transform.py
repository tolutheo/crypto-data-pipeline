"""
Spark transformation layer.

Reads raw JSON from S3, flattens/cleans it, writes Parquet back to S3,
and loads the result into Redshift.

WHY SPARK HERE (not pandas)?
─────────────────────────────
1. The raw JSON from CoinGecko nests arrays (prices, market_caps, volumes)
   that need exploding — Spark's `explode()` + `from_json()` handle this
   declaratively across partitions.
2. As the pipeline grows (more coins, historical backfills), Spark
   distributes the work across an EMR/Glue cluster with zero code changes.
3. Spark writes partitioned Parquet natively, which is the optimal format
   for both Redshift COPY and Athena queries on the data lake.
4. The spark-redshift connector stages data through S3 automatically,
   making the Redshift load a single DataFrame write call.
5. If transformation logic changes, Spark can reprocess months of raw data
   in parallel — something that would be painfully slow row-by-row.
"""

import logging
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    LongType,
    StructField,
    StructType,
)

try:
    from awsglue.utils import getResolvedOptions
    import sys
    _glue_args = getResolvedOptions(sys.argv, [
        "S3_BUCKET", "S3_RAW_PREFIX", "S3_TRANSFORMED_PREFIX",
        "REDSHIFT_HOST", "REDSHIFT_PORT", "REDSHIFT_DB",
        "REDSHIFT_USER", "REDSHIFT_PASSWORD",
        "REDSHIFT_SCHEMA", "REDSHIFT_TABLE",
        "REDSHIFT_IAM_ROLE", "REDSHIFT_TEMP_S3",
    ])
    S3_BUCKET = _glue_args["S3_BUCKET"]
    S3_RAW_PREFIX = _glue_args["S3_RAW_PREFIX"]
    S3_TRANSFORMED_PREFIX = _glue_args["S3_TRANSFORMED_PREFIX"]
    REDSHIFT_HOST = _glue_args["REDSHIFT_HOST"]
    REDSHIFT_PORT = int(_glue_args["REDSHIFT_PORT"])
    REDSHIFT_DB = _glue_args["REDSHIFT_DB"]
    REDSHIFT_USER = _glue_args["REDSHIFT_USER"]
    REDSHIFT_PASSWORD = _glue_args["REDSHIFT_PASSWORD"]
    REDSHIFT_SCHEMA = _glue_args["REDSHIFT_SCHEMA"]
    REDSHIFT_TABLE = _glue_args["REDSHIFT_TABLE"]
    REDSHIFT_IAM_ROLE = _glue_args["REDSHIFT_IAM_ROLE"]
    REDSHIFT_TEMP_S3 = _glue_args["REDSHIFT_TEMP_S3"]
    _RUNNING_IN_GLUE = True
except (ImportError, Exception):
    # Fallback for local development
    from config import (
        S3_BUCKET, S3_RAW_PREFIX, S3_TRANSFORMED_PREFIX,
        REDSHIFT_HOST, REDSHIFT_PORT, REDSHIFT_DB,
        REDSHIFT_USER, REDSHIFT_PASSWORD,
        REDSHIFT_SCHEMA, REDSHIFT_TABLE,
        REDSHIFT_IAM_ROLE, REDSHIFT_TEMP_S3,
    )
    _RUNNING_IN_GLUE = False

SPARK_APP_NAME = "btc-pipeline-transform"

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Schema for the nested arrays in CoinGecko market_chart response:
# { "prices": [[timestamp_ms, price], ...], "market_caps": [...], "total_volumes": [...] }
MARKET_CHART_SCHEMA = StructType([
    StructField("prices", ArrayType(ArrayType(DoubleType()))),
    StructField("market_caps", ArrayType(ArrayType(DoubleType()))),
    StructField("total_volumes", ArrayType(ArrayType(DoubleType()))),
])


def create_spark_session() -> SparkSession:
    """Create a Spark session configured for S3 and Redshift."""
    builder = SparkSession.builder.appName(SPARK_APP_NAME)
    if not _RUNNING_IN_GLUE:
        # Only needed for local dev — Glue provides these automatically
        builder = (
            builder
            .config("spark.jars.packages",
                    "io.github.spark-redshift-community:spark-redshift_2.12:6.2.0-spark_3.5,"
                    "org.apache.hadoop:hadoop-aws:3.3.4")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    return builder.getOrCreate()


def transform_market_chart(spark: SparkSession, input_path: str) -> "DataFrame":
    """Read raw market_chart JSON, explode nested arrays into a flat table.

    Output columns: timestamp, date, price_usd, market_cap_usd, volume_usd
    """
    raw_df = spark.read.option("multiLine", True).json(input_path, schema=MARKET_CHART_SCHEMA)

    # Explode prices array: each element is [timestamp_ms, value]
    prices_df = (
        raw_df
        .select(F.explode("prices").alias("price_pair"))
        .select(
            F.col("price_pair")[0].cast(LongType()).alias("timestamp_ms"),
            F.col("price_pair")[1].alias("price_usd"),
        )
    )

    market_caps_df = (
        raw_df
        .select(F.explode("market_caps").alias("mc_pair"))
        .select(
            F.col("mc_pair")[0].cast(LongType()).alias("timestamp_ms"),
            F.col("mc_pair")[1].alias("market_cap_usd"),
        )
    )

    volumes_df = (
        raw_df
        .select(F.explode("total_volumes").alias("vol_pair"))
        .select(
            F.col("vol_pair")[0].cast(LongType()).alias("timestamp_ms"),
            F.col("vol_pair")[1].alias("volume_usd"),
        )
    )

    # Join on timestamp to get a single flat row per data point
    joined_df = (
        prices_df
        .join(market_caps_df, "timestamp_ms")
        .join(volumes_df, "timestamp_ms")
        .withColumn("timestamp", (F.col("timestamp_ms") / 1000).cast("timestamp"))
        .withColumn("date", F.to_date("timestamp"))
        .drop("timestamp_ms")
        .select("date", "timestamp", "price_usd", "market_cap_usd", "volume_usd")
    )

    return joined_df


def write_parquet_to_s3(df, output_path: str):
    """Write transformed DataFrame as partitioned Parquet to S3."""
    (
        df.write
        .mode("append")
        .partitionBy("date")
        .parquet(output_path)
    )
    logger.info("Wrote Parquet to %s", output_path)


def load_to_redshift(df):
    """Load DataFrame into Redshift using the spark-redshift connector.

    This stages data through S3 (Parquet) then issues a Redshift COPY command.
    """
    redshift_url = (
        f"jdbc:redshift://{REDSHIFT_HOST}:{REDSHIFT_PORT}/{REDSHIFT_DB}"
        f"?user={REDSHIFT_USER}&password={REDSHIFT_PASSWORD}"
    )

    (
        df.write
        .format("io.github.spark_redshift_community.spark.redshift")
        .option("url", redshift_url)
        .option("dbtable", f"{REDSHIFT_SCHEMA}.{REDSHIFT_TABLE}")
        .option("tempdir", REDSHIFT_TEMP_S3)
        .option("aws_iam_role", REDSHIFT_IAM_ROLE)
        .mode("append")
        .save()
    )
    logger.info("Loaded data into Redshift %s.%s", REDSHIFT_SCHEMA, REDSHIFT_TABLE)


def run():
    """Main transformation entry point."""
    spark = create_spark_session()

    today = datetime.now(timezone.utc)
    partition = f"year={today.year}/month={today.month:02d}/day={today.day:02d}"

    input_path = f"s3a://{S3_BUCKET}/{S3_RAW_PREFIX}/market_chart/{partition}/"
    output_path = f"s3a://{S3_BUCKET}/{S3_TRANSFORMED_PREFIX}/{partition}/"

    logger.info("Reading raw data from %s", input_path)
    df = transform_market_chart(spark, input_path)

    df.cache()
    logger.info("Transformed %d rows", df.count())

    # Write to S3 data lake (Parquet)
    write_parquet_to_s3(df, output_path)

    # Load to Redshift (may fail if networking isn't configured)
    try:
        load_to_redshift(df)
    except Exception as e:
        logger.error("Redshift load failed (networking?): %s", e)
        logger.info("Parquet files written to S3 successfully — Redshift load can be retried.")

    spark.stop()
    logger.info("Transform complete")


if __name__ == "__main__":
    run()

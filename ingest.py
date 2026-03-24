"""
Ingestion layer: Fetch BTC data from CoinGecko and store raw JSON in S3.

CoinGecko endpoints used:
  - /coins/bitcoin/market_chart?vs_currency=usd&days=1
    Returns daily price, market_cap, and total_volume arrays.
  - /coins/bitcoin
    Returns a detailed snapshot (supply, community stats, dev data, tickers).
"""

import json
import logging
from datetime import datetime, timezone

import boto3
import requests

from config import (
    BTC_DETAIL_URL,
    BTC_MARKET_CHART_URL,
    S3_BUCKET,
    S3_RAW_PREFIX,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

s3 = boto3.client("s3")


def fetch_market_chart(days: int = 1) -> dict:
    """Fetch BTC price/volume/market_cap time series from CoinGecko."""
    params = {"vs_currency": "usd", "days": days}
    resp = requests.get(BTC_MARKET_CHART_URL, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


def fetch_coin_detail() -> dict:
    """Fetch detailed BTC snapshot (supply, community, dev stats)."""
    params = {
        "localization": "false",
        "tickers": "true",
        "market_data": "true",
        "community_data": "true",
        "developer_data": "true",
    }
    resp = requests.get(BTC_DETAIL_URL, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


def upload_to_s3(data: dict, data_type: str) -> str:
    """Upload raw JSON to S3 partitioned by date and type.

    S3 key pattern: raw/btc/{data_type}/year=YYYY/month=MM/day=DD/{timestamp}.json
    """
    now = datetime.now(timezone.utc)
    partition = f"year={now.year}/month={now.month:02d}/day={now.day:02d}"
    key = f"{S3_RAW_PREFIX}/{data_type}/{partition}/{now.strftime('%Y%m%dT%H%M%SZ')}.json"

    body = json.dumps(data, indent=2)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json")
    logger.info("Uploaded s3://%s/%s (%d bytes)", S3_BUCKET, key, len(body))
    return f"s3://{S3_BUCKET}/{key}"


def run():
    """Main ingestion entry point."""
    logger.info("Starting BTC data ingestion")

    # 1. Market chart (daily OHLC-like data)
    market_data = fetch_market_chart(days=1)
    upload_to_s3(market_data, "market_chart")

    # 2. Detailed coin snapshot
    detail_data = fetch_coin_detail()
    upload_to_s3(detail_data, "coin_detail")

    logger.info("Ingestion complete")


if __name__ == "__main__":
    run()

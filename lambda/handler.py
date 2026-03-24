"""
Lambda handler wrapping the ingestion logic.

Reads config from environment variables (set by CDK).
"""

import json
import logging
import os
from datetime import datetime, timezone

import boto3
import requests

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3 = boto3.client("s3")

COINGECKO_BASE = "https://api.coingecko.com/api/v3"
S3_BUCKET = os.environ["S3_BUCKET"]
S3_RAW_PREFIX = os.environ.get("S3_RAW_PREFIX", "raw/btc")


def fetch_market_chart(days: int = 1) -> dict:
    params = {"vs_currency": "usd", "days": days}
    resp = requests.get(f"{COINGECKO_BASE}/coins/bitcoin/market_chart", params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


def fetch_coin_detail() -> dict:
    params = {
        "localization": "false",
        "tickers": "true",
        "market_data": "true",
        "community_data": "true",
        "developer_data": "true",
    }
    resp = requests.get(f"{COINGECKO_BASE}/coins/bitcoin", params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


def upload_to_s3(data: dict, data_type: str) -> str:
    now = datetime.now(timezone.utc)
    partition = f"year={now.year}/month={now.month:02d}/day={now.day:02d}"
    key = f"{S3_RAW_PREFIX}/{data_type}/{partition}/{now.strftime('%Y%m%dT%H%M%SZ')}.json"

    body = json.dumps(data, indent=2)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json")
    logger.info("Uploaded s3://%s/%s (%d bytes)", S3_BUCKET, key, len(body))
    return f"s3://{S3_BUCKET}/{key}"


def handler(event, context):
    """Lambda entry point. Triggered by EventBridge daily schedule."""
    logger.info("BTC ingestion Lambda triggered: %s", json.dumps(event))

    market_data = fetch_market_chart(days=1)
    market_key = upload_to_s3(market_data, "market_chart")

    detail_data = fetch_coin_detail()
    detail_key = upload_to_s3(detail_data, "coin_detail")

    return {
        "statusCode": 200,
        "body": {
            "market_chart": market_key,
            "coin_detail": detail_key,
        },
    }

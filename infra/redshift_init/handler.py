"""
Custom resource Lambda: Creates Redshift tables and views on stack deploy.
Uses the Redshift Data API (no JDBC/VPC needed).
"""

import json
import time
import boto3
import urllib3

http = urllib3.PoolManager()
client = boto3.client("redshift-data")

DDL_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS public.btc_daily (
        date          DATE          NOT NULL,
        timestamp     TIMESTAMP     NOT NULL,
        price_usd     DECIMAL(18,2) NOT NULL,
        market_cap_usd DECIMAL(22,2),
        volume_usd    DECIMAL(22,2),
        loaded_at     TIMESTAMP     DEFAULT GETDATE()
    )
    DISTSTYLE KEY
    DISTKEY (date)
    SORTKEY (date)
    """,
    """
    CREATE OR REPLACE VIEW public.v_btc_daily_summary AS
    SELECT
        date,
        AVG(price_usd)        AS avg_price,
        MIN(price_usd)        AS low_price,
        MAX(price_usd)        AS high_price,
        MAX(market_cap_usd)   AS market_cap,
        SUM(volume_usd)       AS total_volume,
        MAX(price_usd) - MIN(price_usd) AS daily_range
    FROM public.btc_daily
    GROUP BY date
    ORDER BY date DESC
    """,
    "GRANT USAGE ON SCHEMA public TO PUBLIC",
    "GRANT SELECT ON ALL TABLES IN SCHEMA public TO PUBLIC",
    "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO PUBLIC",
]


def send_cfn_response(event, context, status, data=None):
    body = json.dumps({
        "Status": status,
        "Reason": f"See CloudWatch Log Stream: {context.log_stream_name}",
        "PhysicalResourceId": context.log_stream_name,
        "StackId": event["StackId"],
        "RequestId": event["RequestId"],
        "LogicalResourceId": event["LogicalResourceId"],
        "Data": data or {},
    })
    http.request("PUT", event["ResponseURL"], body=body,
                 headers={"Content-Type": ""})


def wait_for_statement(statement_id):
    """Poll until the statement finishes."""
    while True:
        resp = client.describe_statement(Id=statement_id)
        status = resp["Status"]
        if status == "FINISHED":
            return
        if status in ("FAILED", "ABORTED"):
            raise Exception(f"Statement {statement_id} {status}: {resp.get('Error', 'unknown')}")
        time.sleep(2)


def on_event(event, context):
    """CloudFormation custom resource handler."""
    request_type = event["RequestType"]
    props = event["ResourceProperties"]
    workgroup = props["WorkgroupName"]
    database = props["Database"]

    try:
        if request_type in ("Create", "Update"):
            for sql in DDL_STATEMENTS:
                resp = client.execute_statement(
                    WorkgroupName=workgroup,
                    Database=database,
                    Sql=sql.strip(),
                )
                wait_for_statement(resp["Id"])
                print(f"Executed: {sql[:60]}...")

        # Nothing to do on Delete — leave tables for data retention
        send_cfn_response(event, context, "SUCCESS", {"Status": "OK"})

    except Exception as e:
        print(f"Error: {e}")
        send_cfn_response(event, context, "FAILED", {"Error": str(e)})

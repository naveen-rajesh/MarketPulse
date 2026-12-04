"""Lambda triggered by the `anomalies` topic (MSK event source mapping).

For each anomaly at level major or extreme (info stays in the log only):
  1. dedupe in DynamoDB: one alert per symbol+kind per 5 minutes, enforced with a
     conditional write so concurrent invocations can't both send
  2. publish to SNS (email / SMS / Slack via subscription)
  3. emit a CloudWatch metric using the embedded metric format (just a print,
     no PutMetricData calls, no extra latency)
"""
from __future__ import annotations

import base64
import json
import os
import time

import boto3
from botocore.exceptions import ClientError

TABLE = os.environ.get("DEDUPE_TABLE", "marketpulse-alert-state")
TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")
WINDOW = int(os.environ.get("DEDUPE_SECONDS", "300"))

_ddb = boto3.client("dynamodb")
_sns = boto3.client("sns")


def _records(event: dict):
    for batch in event.get("records", {}).values():
        for rec in batch:
            yield json.loads(base64.b64decode(rec["value"]))


def _claim(symbol: str, kind: str, now: int) -> bool:
    """True if we're the first to alert on symbol+kind in this window."""
    try:
        _ddb.put_item(
            TableName=TABLE,
            Item={"pk": {"S": f"{symbol}#{kind}"}, "until": {"N": str(now + WINDOW)},
                  "ttl": {"N": str(now + WINDOW * 4)}},
            ConditionExpression="attribute_not_exists(pk) OR #u < :now",
            ExpressionAttributeNames={"#u": "until"},
            ExpressionAttributeValues={":now": {"N": str(now)}},
        )
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise


def _metric(kind: str, symbol: str, sent: bool) -> None:
    print(json.dumps({
        "_aws": {"Timestamp": int(time.time() * 1000), "CloudWatchMetrics": [{
            "Namespace": "MarketPulse", "Dimensions": [["Kind"]],
            "Metrics": [{"Name": "Anomalies", "Unit": "Count"},
                        {"Name": "AlertsSent", "Unit": "Count"}]}]},
        "Kind": kind, "Symbol": symbol, "Anomalies": 1, "AlertsSent": int(sent),
    }))


def handler(event, context):
    now = int(time.time())
    sent = 0
    for a in _records(event):
        if a.get("level", "info") == "info":
            _metric(a["kind"], a["symbol"], False)
            continue
        fresh = _claim(a["symbol"], a["kind"], now)
        if fresh and TOPIC_ARN:
            _sns.publish(
                TopicArn=TOPIC_ARN,
                Subject=f"MarketPulse [{a['level']}]: {a['symbol']} {a['kind'].replace('_', ' ')}"[:100],
                Message=f"{a['symbol']} @ {a['price']:.2f}\n" + "\n".join(a["reasons"]),
            )
            sent += 1
        _metric(a["kind"], a["symbol"], fresh)
    return {"sent": sent}

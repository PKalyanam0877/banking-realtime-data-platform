from __future__ import annotations

import json
import os
from datetime import datetime
from urllib.parse import unquote_plus

import boto3


s3_client = boto3.client("s3")

STANDARDIZED_BUCKET = os.getenv("STANDARDIZED_BUCKET", "")
STANDARDIZED_PREFIX = os.getenv("STANDARDIZED_PREFIX", "standardized/raw")


def _normalize_key(key: str) -> str:
    normalized = key.replace(" ", "_").replace("//", "/")
    return normalized.lstrip("/")


def handler(event, context):
    records = event.get("Records", [])
    routed = []

    for record in records:
        source_bucket = record["s3"]["bucket"]["name"]
        source_key = _normalize_key(unquote_plus(record["s3"]["object"]["key"]))
        event_time = record.get("eventTime", datetime.utcnow().isoformat())
        today = datetime.utcnow().strftime("%Y-%m-%d")

        basename = source_key.split("/")[-1]
        region = source_key.split("/")[0] if "/" in source_key else "unknown"

        target_key = f"{STANDARDIZED_PREFIX}/region={region}/ingest_date={today}/{basename}"

        if not STANDARDIZED_BUCKET:
            raise ValueError("STANDARDIZED_BUCKET environment variable must be set.")

        s3_client.copy_object(
            Bucket=STANDARDIZED_BUCKET,
            Key=target_key,
            CopySource={"Bucket": source_bucket, "Key": source_key},
            MetadataDirective="REPLACE",
            Metadata={
                "source_bucket": source_bucket,
                "source_key": source_key,
                "event_time": event_time,
                "normalized_by": "landing_router_lambda",
            },
        )

        routed.append(
            {
                "source_bucket": source_bucket,
                "source_key": source_key,
                "target_bucket": STANDARDIZED_BUCKET,
                "target_key": target_key,
            }
        )

    return {
        "statusCode": 200,
        "body": json.dumps({"routed_objects": routed}),
    }

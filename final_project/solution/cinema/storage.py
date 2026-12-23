import hashlib
import json
import os
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

TOPICS = ("cinema.events", "cinema.profile_changes")
DATASET = os.getenv("DATASET", "fixture")
BUCKET = os.getenv("S3_BUCKET", "cinema")
BASELINE = datetime(2026, 1, 1, tzinfo=timezone.utc)


def now():
    return datetime.now(timezone.utc)


def s3():
    return boto3.client(
        "s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://s3:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "cinemalocal"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "cinema-local-demo-password"),
        region_name="us-east-1",
    )


def ensure_bucket(client):
    try:
        client.head_bucket(Bucket=BUCKET)
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        try:
            client.create_bucket(Bucket=BUCKET)
        except client.exceptions.BucketAlreadyOwnedByYou:
            pass


def get(client, key):
    return client.get_object(Bucket=BUCKET, Key=key)["Body"].read()


def put(client, key, value):
    client.put_object(Bucket=BUCKET, Key=key, Body=value)


def put_once(client, key, value):
    try:
        client.put_object(Bucket=BUCKET, Key=key, Body=value, IfNoneMatch="*")
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
            raise


def keys(client, prefix):
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
    return sorted(item["Key"] for page in pages for item in page.get("Contents", []))


def archive_prefix(topic):
    return f"raw/{DATASET}/{topic}/"


def run_prefix(run_id):
    return f"runs/{DATASET}/{hashlib.sha256(run_id.encode()).hexdigest()}"


def spark_path(key):
    return f"s3a://{BUCKET}/{key}"


def write_json(client, key, payload):
    put(client, key, json.dumps(payload, ensure_ascii=False).encode())


def read_json(client, key):
    return json.loads(get(client, key))

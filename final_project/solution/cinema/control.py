import argparse
import hashlib
import json
from pathlib import Path

from cinema.storage import DATASET, TOPICS, archive_prefix, ensure_bucket, get, keys, put, s3, write_json


def catalogue(client, path):
    value = path.read_bytes()
    digest = hashlib.sha256(value).hexdigest()
    key = f"reference/{DATASET}/{digest}.jsonl"
    put(client, key, value)
    write_json(client, f"reference/{DATASET}/current.json", {"key": key, "sha256": digest})
    print(key)


def status(client):
    for topic in TOPICS:
        offsets = set()
        for key in keys(client, archive_prefix(topic)):
            for line in get(client, key).splitlines():
                row = json.loads(line)
                offsets.add((row["partition"], row["offset"]))
        print(f"{topic}: {len(offsets)} Kafka offsets archived")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["catalogue", "status"])
    parser.add_argument("--catalogue", type=Path, default=Path(f"/inputs/{DATASET}/catalogue.jsonl"))
    args = parser.parse_args()
    client = s3()
    ensure_bucket(client)
    if args.action == "status":
        status(client)
    else:
        catalogue(client, args.catalogue)


if __name__ == "__main__":
    main()

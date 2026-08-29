#!/usr/bin/env python3
"""Independent SHA-256 cross-check for objects landed in the S3-compatible
store (MinIO). Deliberately does not reuse any of the Rust receiver's own
bookkeeping: it downloads the object fresh over the S3 API with boto3 and
hashes the bytes itself, so a bug in the Rust side's self-reported
"assembled_sha256" would not be able to hide from this check.

Usage:
    python3 verify_sha256.py --minio-endpoint http://127.0.0.1:19000 \
        --bucket payload-downlink-integrity --key contact-00 \
        --access-key minioadmin --secret-key minioadmin123 \
        --expect-sha256 <hex> --download-to /tmp/dl.bin
"""
import argparse
import hashlib
import sys

import boto3
from botocore.config import Config


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--minio-endpoint", required=True)
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--key", required=True)
    ap.add_argument("--access-key", required=True)
    ap.add_argument("--secret-key", required=True)
    ap.add_argument("--expect-sha256", required=True)
    ap.add_argument("--download-to", required=True)
    args = ap.parse_args()

    s3 = boto3.client(
        "s3",
        endpoint_url=args.minio_endpoint,
        aws_access_key_id=args.access_key,
        aws_secret_access_key=args.secret_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

    s3.download_file(args.bucket, args.key, args.download_to)

    hasher = hashlib.sha256()
    with open(args.download_to, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            hasher.update(chunk)
    actual = hasher.hexdigest()

    ok = actual == args.expect_sha256.lower()
    print(f"key={args.key} expect={args.expect_sha256} actual={actual} match={ok}")
    if not ok:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

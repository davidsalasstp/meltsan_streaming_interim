#!/usr/bin/env bash
set -euo pipefail
awslocal s3 mb s3://poc-dms-staging || true
awslocal s3 mb s3://poc-dms-warehouse || true
echo "LocalStack S3 buckets ready: poc-dms-staging, poc-dms-warehouse"

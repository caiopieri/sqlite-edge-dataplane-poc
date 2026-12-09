#!/usr/bin/env bash
set -euo pipefail

echo "=== Environment Inspection ==="
uname -a
nproc
free -h
rustc --version
grep -m1 -oE 'pku|ospke' /proc/cpuinfo || echo "NO_PKU"
which docker minio || true

USE_S3=0
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  if bash scripts/start_minio.sh; then
    export S3_ENDPOINT="http://127.0.0.1:9000"
    export S3_BUCKET="poc-wal"
    export S3_REGION="us-east-1"
    export S3_ACCESS_KEY="minioadmin"
    export S3_SECRET_KEY="minioadmin"
    USE_S3=1
  else
    echo "Docker S3 container startup failed; falling back to object_store::local::LocalFileSystem"
  fi
else
  echo "Docker unavailable; falling back to object_store::local::LocalFileSystem"
fi

cleanup() {
  if [ "$USE_S3" -eq 1 ]; then
    docker rm -f "${S3_CONTAINER_NAME:-poc-minio}" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

cargo build --release --all-targets

if [ "$USE_S3" -eq 1 ]; then
  if ! ./target/release/poc_runner --init-s3-check --s3-endpoint "$S3_ENDPOINT" --s3-bucket "$S3_BUCKET" --s3-access-key "$S3_ACCESS_KEY" --s3-secret-key "$S3_SECRET_KEY"; then
    echo "S3 PutMode::Create verification failed; falling back explicitly to LocalFileSystem"
    unset S3_ENDPOINT S3_BUCKET S3_REGION S3_ACCESS_KEY S3_SECRET_KEY
    USE_S3=0
  fi
fi

cargo test --release -- --nocapture --test-threads=1

if [ "$USE_S3" -eq 1 ]; then
  ./target/release/poc_runner --all \
    --s3-endpoint "$S3_ENDPOINT" \
    --s3-bucket "$S3_BUCKET" \
    --s3-access-key "$S3_ACCESS_KEY" \
    --s3-secret-key "$S3_SECRET_KEY" \
    --output-json artifacts/results.json \
    --metering-jsonl artifacts/metering.jsonl \
    --report-md artifacts/report.md
else
  ./target/release/poc_runner --all \
    --local-store /tmp/sqlite_edge_poc_work/local_object_store \
    --output-json artifacts/results.json \
    --metering-jsonl artifacts/metering.jsonl \
    --report-md artifacts/report.md
fi

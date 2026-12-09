#!/usr/bin/env bash
set -euo pipefail

CONTAINER_NAME="${S3_CONTAINER_NAME:-poc-minio}"
PORT="${S3_PORT:-9000}"
ACCESS_KEY="${S3_ACCESS_KEY:-minioadmin}"
SECRET_KEY="${S3_SECRET_KEY:-minioadmin}"
BUCKET="${S3_BUCKET:-poc-wal}"

docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true

start_minio_img() {
  local img="$1"
  echo "Trying MinIO image: $img"
  if timeout 45 docker pull "$img"; then
    docker run -d --name "$CONTAINER_NAME" \
      -p "${PORT}:9000" \
      -e "MINIO_ROOT_USER=${ACCESS_KEY}" \
      -e "MINIO_ROOT_PASSWORD=${SECRET_KEY}" \
      "$img" server /data --address ":9000" >/dev/null
    return 0
  fi
  return 1
}

start_rustfs_img() {
  local img="rustfs/rustfs:latest"
  echo "Trying RustFS S3-compatible image: $img"
  if timeout 45 docker pull "$img"; then
    docker run -d --name "$CONTAINER_NAME" \
      -p "${PORT}:9000" \
      -e "RUSTFS_ACCESS_KEY=${ACCESS_KEY}" \
      -e "RUSTFS_SECRET_KEY=${SECRET_KEY}" \
      -e "RUSTFS_ADDRESS=:9000" \
      "$img" >/dev/null
    return 0
  fi
  return 1
}

STARTED=0
for img in "minio/minio:latest" "quay.io/minio/minio:latest" "cgr.dev/chainguard/minio:latest"; do
  if start_minio_img "$img"; then
    STARTED=1
    echo "Started S3 container using $img"
    break
  fi
done

if [ "$STARTED" -eq 0 ]; then
  if start_rustfs_img; then
    STARTED=1
    echo "Started S3 container using rustfs/rustfs:latest"
  fi
fi

if [ "$STARTED" -eq 0 ]; then
  echo "ERROR: Could not pull any S3 container image." >&2
  exit 1
fi

echo "Waiting for S3 server on 127.0.0.1:${PORT}..."
for i in $(seq 1 40); do
  if curl -s -o /dev/null "http://127.0.0.1:${PORT}/minio/health/live" || curl -s -o /dev/null "http://127.0.0.1:${PORT}/health" || curl -s -o /dev/null "http://127.0.0.1:${PORT}/"; then
    sleep 1
    echo "S3 server TCP port is up (attempt $i)."
    exit 0
  fi
  sleep 0.5
done

echo "S3 server did not become ready in time" >&2
docker logs "$CONTAINER_NAME" || true
exit 1

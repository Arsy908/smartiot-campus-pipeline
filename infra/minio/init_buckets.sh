#!/usr/bin/env sh
set -eu

ENDPOINT="${MINIO_ENDPOINT:-http://minio:9000}"

echo "Waiting for MinIO at ${ENDPOINT}..."
ATTEMPTS=0
until mc alias set local "${ENDPOINT}" "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}" >/dev/null 2>&1; do
  ATTEMPTS=$((ATTEMPTS + 1))
  if [ "${ATTEMPTS}" -ge 30 ]; then
    echo "ERROR: MinIO did not become ready in time." >&2
    exit 1
  fi
  sleep 2
done

for BUCKET in \
  "${MINIO_BUCKET_RAW:-iot-raw}" \
  "${MINIO_BUCKET_QUARANTINE:-iot-quarantine}" \
  "${MINIO_BUCKET_CHECKPOINT:-iot-checkpoints}"; do
  mc mb --ignore-existing "local/${BUCKET}"
  echo "Ensured bucket exists: ${BUCKET}"
done

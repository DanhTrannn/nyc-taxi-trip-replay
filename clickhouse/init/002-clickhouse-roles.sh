#!/bin/sh
set -eu

password=${FLINK_WRITER_PASSWORD:?FLINK_WRITER_PASSWORD must be set}
if ! printf '%s\n' "$password" | sh /opt/nyc/check-password.sh; then
  echo "FLINK_WRITER_PASSWORD must contain exactly 64 lowercase hexadecimal characters" >&2
  exit 1
fi

password_hash=$(printf '%s' "$password" | sha256sum | cut -d ' ' -f 1)
if ! clickhouse-client --multiquery >/dev/null 2>&1 <<SQL
CREATE USER IF NOT EXISTS flink_writer IDENTIFIED WITH sha256_hash BY '$password_hash';
SQL
then
  echo "ClickHouse init failed; client error output suppressed" >&2
  exit 1
fi

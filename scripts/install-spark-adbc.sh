#!/usr/bin/env bash
# Install the native Spark ADBC driver into the Linux AMD64 CI virtual environment.
set -euo pipefail

: "${VIRTUAL_ENV:?Activate the target virtual environment first}"
: "${RUNNER_TEMP:?Use an isolated CI temporary directory}"
work=$(mktemp -d "$RUNNER_TEMP/dbc.XXXXXX")
trap 'rm -rf -- "$work"' EXIT

dbc_version=0.3.1
dbc_sha256=d394fe15226c3db4a980568f2b3aff049c58ef2badea6cbb711bc4cf3b7b2ed7
curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
  --connect-timeout 10 --max-time 60 --retry 3 --output "$work/dbc.tar.gz" \
  "https://dbc.columnar.tech/$dbc_version/dbc-linux-amd64-$dbc_version.tar.gz"
echo "$dbc_sha256  $work/dbc.tar.gz" | sha256sum --check
tar -xzf "$work/dbc.tar.gz" -C "$work" dbc

# dbc verifies the native driver's signature before use.
"$work/dbc" install 'spark=0.5.0'
test -f "$VIRTUAL_ENV/etc/adbc/drivers/spark.toml"

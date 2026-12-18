#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DATA_DIR="${ROOT_DIR}/benchmark/datasets"
mkdir -p "${DATA_DIR}/tranco" "${DATA_DIR}/twitter"

echo "==> Downloading Tranco Top 1M Domains (~9 MB zip)..."
if [[ ! -f "${DATA_DIR}/tranco/top-1m.csv" ]]; then
  curl -fSL "https://tranco-list.eu/top-1m.csv.zip" -o "${DATA_DIR}/tranco/top-1m.csv.zip"
  unzip -o "${DATA_DIR}/tranco/top-1m.csv.zip" -d "${DATA_DIR}/tranco"
  rm -f "${DATA_DIR}/tranco/top-1m.csv.zip"
else
  echo "    already exists: ${DATA_DIR}/tranco/top-1m.csv"
fi

for cluster in cluster052 cluster048 cluster012; do
  target="${DATA_DIR}/twitter/${cluster}.csv"
  if [[ ! -f "${target}" ]]; then
    echo "==> Downloading Twitter Cache Trace sample (${cluster})..."
    curl -fSL "https://raw.githubusercontent.com/twitter/cache-trace/master/samples/2020Mar/${cluster}" -o "${target}"
  else
    echo "    already exists: ${target}"
  fi
done

echo "==> Datasets ready:"
wc -l "${DATA_DIR}/tranco/top-1m.csv" "${DATA_DIR}/twitter/"*.csv

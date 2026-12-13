#!/usr/bin/env bash
# Phase 1: load MetroPT-3 and the failure reports into HDFS.
# Run inside the client container: bash scripts/phase1_hdfs.sh
set -euo pipefail
cd "$(dirname "$0")/.."

RAW="data/raw/MetroPT3(AirCompressor).csv"
FAILURES="data/failures.csv"

for f in "$RAW" "$FAILURES"; do
  [[ -f "$f" ]] || { echo "Missing file: $f" >&2; exit 1; }
done

mkdir -p logs
LOG="logs/phase1_hdfs-$(date +%Y%m%d-%H%M%S).log"

run() { echo; echo "\$ $*"; "$@"; }

{
  echo "=== Phase 1: HDFS storage, $(date) ==="
  echo "Data rows (without header): $(($(wc -l < "$RAW") - 1))"
  run ls -lh "$RAW"
  run hdfs dfs -mkdir -p /project/raw /project/reference /project/processed /project/output
  run hdfs dfs -put -f "$RAW" /project/raw/metropt3.csv
  run hdfs dfs -put -f "$FAILURES" /project/reference/failures.csv
  run hdfs dfs -ls -R -h /project
  run hdfs dfs -du -h /project
  run hdfs fsck /project -files -blocks
  echo
  echo "=== Done ==="
} 2>&1 | tee "$LOG"

echo "Log saved to $LOG"

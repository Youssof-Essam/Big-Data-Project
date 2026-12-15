#!/usr/bin/env bash
# Phase 4, inside the client container: bash scripts/phase4.sh
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs results/phase4
export PYTHONUNBUFFERED=1
LOG="logs/phase4_streaming-$(date +%Y%m%d-%H%M%S).log"
spark-submit --master "local[2]" --driver-memory 1g src/spark/advanced_analytics.py 2>&1 | tee "$LOG"
jupyter nbconvert --to notebook --execute --inplace notebooks/05_structured_streaming.ipynb 2>&1 | tee -a "$LOG"
echo "Log saved to $LOG"

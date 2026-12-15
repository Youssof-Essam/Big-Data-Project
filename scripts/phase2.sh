
#!/usr/bin/env bash
# Phase 2, inside the client container:
#   bash scripts/phase2.sh clean   only the cleaning job
#   bash scripts/phase2.sh         cleaning job, then all Phase 2 notebooks
#
# Spark runs as local[2] unless BDA_MASTER points to the cluster.

set -euo pipefail

cd "$(dirname "$0")/.."

mkdir -p logs

export PYTHONUNBUFFERED=1
export BDA_MASTER="${BDA_MASTER:-local[2]}"

STAMP="$(date +%Y%m%d-%H%M%S)"

echo "=== Cleaning job ($BDA_MASTER) ==="

spark-submit \
    --driver-memory 1536m \
    src/spark/clean_eda.py \
    2>&1 | tee "logs/phase2_clean-$STAMP.log"

if [[ "${1:-}" != "clean" ]]; then

    NOTEBOOKS=(
        "notebooks/02_distributed_data_processing_and_eda.ipynb"
        "notebooks/03_analogue_sensor_behaviour_and_relationships.ipynb"
        "notebooks/04_digital_sensor_profiles_temporal_and_failure_analysis.ipynb"
    )

    for NOTEBOOK in "${NOTEBOOKS[@]}"; do

        echo "=== Executing $NOTEBOOK ==="

        NOTEBOOK_NAME="$(basename "$NOTEBOOK" .ipynb)"

        jupyter nbconvert \
            --to notebook \
            --execute \
            --inplace \
            --ExecutePreprocessor.timeout=1800 \
            "$NOTEBOOK" \
            2>&1 | tee "logs/${NOTEBOOK_NAME}-$STAMP.log"

    done
fi

echo "=== Phase 2 completed successfully ==="

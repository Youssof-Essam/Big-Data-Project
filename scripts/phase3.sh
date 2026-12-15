#!/bin/bash
set -euo pipefail

cd /workspace

JAR="/opt/hadoop-3.3.6/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar"
RESULTS="/workspace/results/phase3"
RUN_ID=$(date +%Y%m%d_%H%M%S)

export PHASE3_RUN_ID="$RUN_ID"

mkdir -p "$RESULTS"

echo "========== PHASE 3 FINAL RUN: $RUN_ID =========="

TIMES="$RESULTS/hadoop_times_${RUN_ID}.csv"
echo "size,execution_time_sec" > "$TIMES"

for SIZE in 10 50 100
do
    OUTPUT="/project/phase3/mr_bench_${RUN_ID}_${SIZE}"
    LOCAL_OUTPUT="$RESULTS/mr_bench_${RUN_ID}_${SIZE}.tsv"

    echo "Running Hadoop Streaming: ${SIZE}%"

    START=$(date +%s%N)

    hadoop jar "$JAR" \
      -files /workspace/src/mapreduce/mapper.py,/workspace/src/mapreduce/combiner.py,/workspace/src/mapreduce/reducer.py \
      -mapper "python3 mapper.py" \
      -combiner "python3 combiner.py" \
      -reducer "python3 reducer.py" \
      -input "/project/phase3/input_$SIZE" \
      -output "$OUTPUT" \
      -numReduceTasks 1

    END=$(date +%s%N)

    ELAPSED=$(python3 -c "print(($END-$START)/1e9)")
    echo "$SIZE,$ELAPSED" >> "$TIMES"

    hdfs dfs -getmerge "$OUTPUT" "$LOCAL_OUTPUT"

    echo "Hadoop $SIZE%: $ELAPSED seconds"
done

echo "========== RUNNING FOUR-METHOD BENCHMARK =========="

spark-submit /workspace/src/spark/benchmark.py

echo "========== PHASE 3 COMPLETED =========="
echo "Benchmark: $RESULTS/benchmark_results.csv"

#!/usr/bin/env bash
# Usage: ./run_job.sh <hdfs_input> <hdfs_output> [combiner|nocombiner]
# Run inside the container:  cd /workspace/mapreduce && ./run_job.sh /data/raw/flights.csv /output/mr_avg_delay combiner
set -euo pipefail
cd "$(dirname "$0")"

INPUT=${1:?usage: run_job.sh <hdfs_input> <hdfs_output> [combiner|nocombiner]}
OUTPUT=${2:?usage: run_job.sh <hdfs_input> <hdfs_output> [combiner|nocombiner]}
MODE=${3:-combiner}

mkdir -p /workspace/logs /workspace/results
NAME=$(basename "$OUTPUT")
LOG=/workspace/logs/mr_${NAME}_${MODE}.log

hdfs dfs -rm -r -f "$OUTPUT" > /dev/null

COMBINER_ARGS=()
if [ "$MODE" = "combiner" ]; then
  COMBINER_ARGS=(-combiner "python3 combiner.py")
fi

START=$(date +%s%3N)
# generic options (-D) must come BEFORE the streaming options
hadoop jar "$HADOOP_STREAMING_JAR" \
  -D mapreduce.job.reduces=1 \
  -D mapreduce.job.name="avg_delay_${MODE}_${NAME}" \
  -files mapper.py,combiner.py,reducer.py \
  -mapper "python3 mapper.py" \
  "${COMBINER_ARGS[@]}" \
  -reducer "python3 reducer.py" \
  -input "$INPUT" \
  -output "$OUTPUT" 2>&1 | tee "$LOG"
END=$(date +%s%3N)

echo "WALL_TIME_MS=$((END - START)) MODE=${MODE} INPUT=${INPUT}" | tee -a "$LOG"
hdfs dfs -cat "$OUTPUT"/part-* | sort > "/workspace/results/${NAME}_${MODE}.txt"
echo "Results saved to /workspace/results/${NAME}_${MODE}.txt"

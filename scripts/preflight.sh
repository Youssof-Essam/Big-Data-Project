#!/usr/bin/env bash
# Run:  docker compose exec client bash scripts/preflight.sh
set -uo pipefail
cd /workspace || exit 1
mkdir -p logs
LOG="logs/preflight-$(date +%Y%m%d-%H%M%S).log"
exec > >(tee "$LOG") 2>&1

PASS=0; FAIL=0
T=$(mktemp -d); H=/tmp/preflight-$$
trap 'hdfs dfs -rm -r -f -skipTrash "$H" >/dev/null 2>&1; rm -rf "$T"' EXIT

check() {                       # check "title" function
  if "$2" >"$T/out" 2>&1; then echo "[PASS] $1"; PASS=$((PASS+1))
  else echo "[FAIL] $1"; tail -n 25 "$T/out" | sed 's/^/       /'; FAIL=$((FAIL+1)); fi
}

# ---------- HDFS ----------
hdfs_nodes() { hdfs dfsadmin -report -live | grep -E 'Live datanodes \(([2-9]|[1-9][0-9]+)\)'; }
hdfs_dirs()  { hdfs dfs -test -d /spark-events && hdfs dfs -test -d /tmp/logs; }
hdfs_rw() {
  printf 'big data\nbig cluster\ndata data\n' > "$T/in.txt"
  hdfs dfs -mkdir -p "$H" && hdfs dfs -put -f "$T/in.txt" "$H/in.txt" &&
  hdfs dfs -cat "$H/in.txt" | cmp - "$T/in.txt"
}

# ---------- YARN + MapReduce ----------
yarn_nodes() { [ "$(yarn node -list 2>/dev/null | grep -c RUNNING)" -ge 2 ]; }
streaming() {
  cat > "$T/mapper.py" <<'PY'
import sys
for line in sys.stdin:
    for w in line.split():
        print(f"{w}\t1")
PY
  cat > "$T/reducer.py" <<'PY'
import sys
from itertools import groupby
rows = (l.rstrip("\n").split("\t") for l in sys.stdin)
for word, group in groupby(rows, key=lambda r: r[0]):
    print(f"{word}\t{sum(int(r[1]) for r in group)}")
PY
  mapred streaming -files "$T/mapper.py,$T/reducer.py" \
    -mapper "python3 mapper.py" -combiner "python3 reducer.py" -reducer "python3 reducer.py" \
    -input "$H/in.txt" -output "$H/mr-out" 2>&1 | tee "$T/mr.log"
  grep -o 'application_[0-9_]*' "$T/mr.log" | head -n 1 > "$T/appid"
  hdfs dfs -cat "$H/mr-out/part-*" | grep -P '^data\t3$'
}
yarn_logs() {
  local app; app=$(cat "$T/appid") || return 1
  for _ in $(seq 1 20); do
    yarn logs -applicationId "$app" 2>/dev/null | grep -q 'LogType' && return 0
    sleep 3
  done
  echo "no aggregated logs for $app"; return 1
}
job_history() {
  local job; job=$(sed 's/application/job/' "$T/appid")
  for _ in $(seq 1 20); do
    curl -s http://historyserver:19888/ws/v1/history/mapreduce/jobs | grep -q "$job" && return 0
    sleep 3
  done
  return 1
}

# ---------- Spark ----------
cat > "$T/spark_test.py" <<'PY'
import sys
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName("preflight").getOrCreate()
df = spark.read.text(sys.argv[1])
words = df.select(F.explode(F.split("value", " ")).alias("w")).groupBy("w").count()
assert dict(words.collect())["data"] == 3
print("APPID=" + spark.sparkContext.applicationId)
spark.stop()
PY
cat > "$T/libs_test.py" <<'PY'
import time, pandas, pyarrow, matplotlib, seaborn, sklearn
from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegression
spark = SparkSession.builder.appName("preflight-libs").getOrCreate()
df = spark.range(200).selectExpr("cast(id % 10 as double) x", "cast(id % 10 > 4 as double) label")
assert len(df.toPandas()) == 200
data = VectorAssembler(inputCols=["x"], outputCol="features").transform(df)
LogisticRegression(maxIter=5).fit(data)
q = (spark.readStream.format("rate").option("rowsPerSecond", 5).load()
     .writeStream.format("memory").queryName("r").outputMode("append").start())
time.sleep(10)
assert spark.table("r").count() > 0
q.stop()
spark.stop()
PY
spark_workers() { curl -s http://spark-master:8080/json/ | python3 -c 'import sys,json; sys.exit(0 if json.load(sys.stdin)["aliveworkers"]>=2 else 1)'; }
spark_standalone() { spark-submit --conf spark.cores.max=2 "$T/spark_test.py" "$H/in.txt" 2>&1 | tee "$T/sa.log"; grep -q '^APPID=' "$T/sa.log"; }
spark_events() { local id; id=$(sed -n 's/^APPID=//p' "$T/sa.log"); [ -n "$id" ] && hdfs dfs -ls "/spark-events/$id"; }
spark_yarn() { spark-submit --master yarn --deploy-mode client --num-executors 1 --executor-memory 512m "$T/spark_test.py" "$H/in.txt" 2>&1 | tee "$T/yarn.log"; grep -q '^APPID=' "$T/yarn.log"; }
libs() { spark-submit --conf spark.cores.max=2 "$T/libs_test.py"; }

# ---------- Web UIs through the gateway ----------
web_uis() {
  local bad=0 p code
  for p in 9870 9864 9865 8088 8042 8043 19888 8080 8081 8082 18080; do
    code=$(curl -s -o /dev/null -w '%{http_code}' "http://gateway:$p/")
    case "$code" in 2*|3*) ;; *) echo "port $p -> HTTP $code"; bad=1 ;; esac
  done
  code=$(curl -s -o /dev/null -w '%{http_code}' "http://localhost:8888/api")
  [ "$code" = 200 ] || { echo "Jupyter -> HTTP $code"; bad=1; }
  return $bad
}
# The exact click that used to fail: application -> logs
log_links() {
  local app nodeid cid
  app=$(cat "$T/appid") || return 1
  curl -s "http://gateway:8088/ws/v1/cluster/apps/$app/appattempts" > "$T/att.json"
  if grep -E '(nodemanager[0-9]+:8042|historyserver:19888|resourcemanager:8088)' "$T/att.json"; then
    echo "a link still uses a container name"; return 1
  fi
  read -r nodeid cid < <(python3 -c 'import sys,json; a=json.load(open(sys.argv[1]))["appAttempts"]["appAttempt"][0]; print(a["nodeId"], a["containerId"])' "$T/att.json")
  curl -sfL "http://historyserver:19888/jobhistory/logs/$nodeid/$cid/$cid/root" | grep -q 'Log Type'
}

echo "=== BDA cluster pre-flight  $(date) ==="
check "HDFS: 2 DataNodes alive"                       hdfs_nodes
check "HDFS: /spark-events and /tmp/logs exist"       hdfs_dirs
check "HDFS: write and read a file"                   hdfs_rw
check "YARN: 2 NodeManagers running"                  yarn_nodes
check "MapReduce: Hadoop Streaming with Python"       streaming
check "YARN: aggregated logs available"               yarn_logs
check "History Server: job is listed"                 job_history
check "Spark standalone: 2 workers"                   spark_workers
check "Spark standalone: PySpark job on HDFS"         spark_standalone
check "Spark: event log saved for history server"     spark_events
check "Spark on YARN: PySpark job"                    spark_yarn
check "pandas + MLlib + Structured Streaming"         libs
check "Web UIs and Jupyter answer"                    web_uis
check "Application 'logs' link opens"                 log_links

echo "=== PASS: $PASS   FAIL: $FAIL   (log: $LOG) ==="
[ "$FAIL" -eq 0 ]
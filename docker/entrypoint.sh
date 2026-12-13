#!/usr/bin/env bash
set -euo pipefail

ROLE="${1:-client}"

# Take the latest config files from the project folder (no rebuild needed after edits)
SRC=/workspace/docker/config
if [ -d "$SRC" ]; then
  cp "$SRC"/*.xml "$HADOOP_CONF_DIR"/
  cp "$SRC"/spark-defaults.conf "$SPARK_CONF_DIR"/
fi

# Keep the Java daemons small (laptop friendly)
hadoop_daemon() { export HADOOP_HEAPSIZE_MAX="${DAEMON_HEAP:-512m}"; exec "$@"; }
spark_daemon()  { export SPARK_NO_DAEMONIZE=true SPARK_DAEMON_MEMORY="${DAEMON_HEAP:-512m}"; exec "$@"; }

case "$ROLE" in
  namenode)
    if [ ! -d "/hadoop/dfs/name/current" ]; then
      echo "Formatting HDFS NameNode..."
      hdfs namenode -format -force -nonInteractive
    fi
    hadoop_daemon hdfs namenode
    ;;
  datanode)        hadoop_daemon hdfs datanode ;;
  resourcemanager) hadoop_daemon yarn resourcemanager ;;
  nodemanager)     hadoop_daemon yarn nodemanager ;;
  historyserver)   hadoop_daemon mapred historyserver ;;
  spark-master)    spark_daemon "${SPARK_HOME}/sbin/start-master.sh" ;;
  spark-worker)    spark_daemon "${SPARK_HOME}/sbin/start-worker.sh" spark://spark-master:7077 ;;
  spark-history)   spark_daemon "${SPARK_HOME}/sbin/start-history-server.sh" ;;
  hdfs-init)
    need="${HDFS_REPLICATION:-2}"
    hdfs dfsadmin -safemode wait
    live=0
    for _ in $(seq 1 40); do
      live=$(hdfs dfsadmin -report -live 2>/dev/null | sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p' || true)
      [ "${live:-0}" -ge "$need" ] && break
      sleep 3
    done
    [ "${live:-0}" -ge "$need" ] || { echo "Only ${live:-0} DataNodes registered, need $need"; exit 1; }
    hdfs dfs -mkdir -p /tmp/logs /spark-events /user/root
    hdfs dfs -chmod 1777 /tmp /tmp/logs /spark-events
    echo "HDFS is ready."
    ;;
  client)
    echo "Starting JupyterLab. Run jobs with: docker compose exec client bash"
    exec jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root --ServerApp.root_dir=/workspace
    ;;
  *)
    echo "Unknown role: $ROLE"
    exit 1
    ;;
esac
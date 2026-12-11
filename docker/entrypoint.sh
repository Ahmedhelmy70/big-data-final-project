#!/usr/bin/env bash
set -e

# Stale PID files from a previous run make Hadoop think daemons are still up
rm -rf "${HADOOP_PID_DIR}" && mkdir -p "${HADOOP_PID_DIR}"

# Format the NameNode ONLY on first start (re-formatting wipes HDFS)
if [ ! -d /hadoop-data/namenode/current ]; then
  echo ">>> First run: formatting NameNode"
  hdfs namenode -format -force -nonInteractive
fi

echo ">>> Starting HDFS"
hdfs --daemon start namenode
hdfs --daemon start datanode

echo ">>> Starting YARN + JobHistory"
yarn --daemon start resourcemanager
yarn --daemon start nodemanager
mapred --daemon start historyserver

hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /user/root /tmp

echo ">>> Ready: Jupyter http://localhost:8888 (token: ${JUPYTER_TOKEN}) | HDFS http://localhost:9870 | YARN http://localhost:8088"
exec jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root \
     --notebook-dir=/workspace --ServerApp.token="${JUPYTER_TOKEN}"

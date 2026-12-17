#!/usr/bin/env bash
# Demo cụm phân tán đa tiến trình trên một máy (không cần Docker):
#   HDFS 1 NameNode + 2 DataNode (replication 2) + Spark local-cluster
#   2 worker/executor, đối soát dữ liệu mẫu đọc/ghi hdfs://.
# Cần: HADOOP_HOME trỏ tới bản Hadoop 3.x, JAVA_HOME Java 17, pyspark.
# Triển khai nhiều máy thật: dùng docker-compose.yml + run_hdfs_demo.sh.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${HADOOP_HOME:?Dat HADOOP_HOME toi thu muc Hadoop 3.x}"
: "${JAVA_HOME:?Dat JAVA_HOME toi Java 17}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$PWD/data/cluster/hdfs-conf}"
mkdir -p "$HADOOP_CONF_DIR" data/cluster/namenode data/cluster/datanode1 data/cluster/datanode2
cat > "$HADOOP_CONF_DIR/core-site.xml" <<EOF
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://localhost:9000</value></property>
</configuration>
EOF
cat > "$HADOOP_CONF_DIR/hdfs-site.xml" <<EOF
<configuration>
  <property><name>dfs.replication</name><value>2</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file://$PWD/data/cluster/namenode</value></property>
  <property><name>dfs.permissions.enabled</name><value>false</value></property>
</configuration>
EOF
cp "$HADOOP_HOME/etc/hadoop/hadoop-env.sh" "$HADOOP_CONF_DIR/" 2>/dev/null || true
echo "export JAVA_HOME=$JAVA_HOME" >> "$HADOOP_CONF_DIR/hadoop-env.sh"
[ -d data/cluster/namenode/current ] || hdfs namenode -format -force -nonInteractive
hdfs --daemon start namenode
hdfs --daemon start datanode -Ddfs.datanode.address=127.0.0.1:9866 \
  -Ddfs.datanode.http.address=127.0.0.1:9864 \
  -Ddfs.datanode.data.dir="file://$PWD/data/cluster/datanode1"
mkdir -p data/cluster/pid2 data/cluster/log2
HADOOP_PID_DIR="$PWD/data/cluster/pid2" HADOOP_LOG_DIR="$PWD/data/cluster/log2" \
hdfs --daemon start datanode -Ddfs.datanode.address=127.0.0.1:9869 \
  -Ddfs.datanode.http.address=127.0.0.1:9865 \
  -Ddfs.datanode.ipc.address=127.0.0.1:9868 \
  -Ddfs.datanode.data.dir="file://$PWD/data/cluster/datanode2"
sleep 8
hdfs dfsadmin -report | grep -E "Live datanodes|DFS Used|Missing blocks"
hdfs dfs -mkdir -p /cs330/raw-sample
hdfs dfs -put -f data/sample/raw/ledger data/sample/raw/switch \
  data/sample/raw/ground_truth /cs330/raw-sample/
PY="${PYTHON:-python3}"
HDFS_NAMENODE=hdfs://localhost:9000 "$PY" src/reconcile.py \
  --master "local-cluster[2,2,1024]" \
  --raw hdfs://localhost:9000/cs330/raw-sample \
  --output hdfs://localhost:9000/cs330/serving-cluster \
  --as-of 2026-12-02T00:00:00Z \
  --ground-truth hdfs://localhost:9000/cs330/raw-sample/ground_truth/expected_issue.csv
# Block tao truoc khi DataNode thu hai san sang co the under-replicated:
# nang replication ve 2 va kiem tra fsck truoc khi khang dinh dat RF=2.
hdfs dfs -setrep -R 2 /cs330 || true
sleep 5
hdfs fsck /cs330 -files -blocks -locations 2>/dev/null | grep -E "Status:|Under-replicated|Missing|Total blocks" || true
hdfs dfsadmin -report | grep -E "Live datanodes|Under replicated|Missing blocks"
hdfs dfs -ls /cs330/serving-cluster
hdfs dfs -cat /cs330/serving-cluster/kpi.json | head -30
echo "Dung cum: hdfs --daemon stop datanode (2 lan) va hdfs --daemon stop namenode"

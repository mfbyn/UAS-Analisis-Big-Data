#!/usr/bin/env bash
# Jalur lanjutan (bonus): event kejahatan 2025 -> Kafka -> Spark Structured Streaming -> Cassandra.
# Prasyarat: klaster berjalan (`docker compose up -d`) dan scripts/run_spark.sh sudah dijalankan
# (butuh data bersih di HDFS). Butuh koneksi internet untuk mengunduh paket Kafka & Cassandra connector.
#   bash scripts/run_streaming.sh             # laju default 2000 event/detik
#   LAJU=5000 bash scripts/run_streaming.sh
set -euo pipefail
export MSYS_NO_PATHCONV=1

LAJU="${LAJU:-2000}"
TOPIC="kejahatan"
EVENTS="data/events/events_2025.jsonl"
PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"
KAFKA_BIN="/opt/kafka/bin"

echo "== 1. Menyalakan Kafka dan Cassandra =="
docker compose up -d kafka cassandra
echo -n "   menunggu Cassandra siap (status UN dan port CQL menerima koneksi)"
until docker compose exec -T cassandra nodetool status 2>/dev/null | grep -q '^UN' \
   && docker compose exec -T cassandra cqlsh -e "DESCRIBE KEYSPACES" >/dev/null 2>&1; do
  echo -n "."; sleep 5
done
echo " siap"

echo "== 2. Skema Cassandra (keyspace uas, tabel kasus_per_jam) =="
docker compose exec -T cassandra cqlsh < cassandra/schema.cql

echo "== 3. Topic Kafka '${TOPIC}' (dibuat ulang agar run dapat diulang) =="
docker compose exec -T kafka ${KAFKA_BIN}/kafka-topics.sh --bootstrap-server kafka:9092 \
  --delete --if-exists --topic "${TOPIC}"
sleep 3
docker compose exec -T kafka ${KAFKA_BIN}/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --topic "${TOPIC}" --partitions 3 --replication-factor 1

if [ ! -s "${EVENTS}" ]; then
  echo "== 4. Ekspor event 2025 dari Parquet bersih ke JSON Lines =="
  docker compose exec -T spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --executor-memory 1g \
    --conf spark.hadoop.dfs.replication=1 /opt/jobs/export_events.py
  docker compose exec -T namenode mkdir -p /data/events
  docker compose exec -T namenode rm -f "/${EVENTS}"
  docker compose exec -T namenode hdfs dfs -getmerge /user/hadoop/events/kejahatan_2025 "/${EVENTS}"
  docker compose exec -T namenode rm -f "/data/events/.events_2025.jsonl.crc"
else
  echo "== 4. ${EVENTS} sudah ada, ekspor dilewati =="
fi
echo "   jumlah event: $(wc -l < "${EVENTS}")"

echo "== 5. Menjalankan job Spark Structured Streaming (latar belakang) =="
docker compose exec -T namenode hdfs dfs -rm -r -f /user/hadoop/checkpoint/streaming
docker compose exec -T spark-master rm -f /tmp/streaming.log
docker compose exec -d spark-master sh -c "/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --total-executor-cores 1 --executor-memory 1g \
  --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.hadoop.dfs.replication=1 \
  --packages ${PACKAGES} /opt/jobs/streaming.py > /tmp/streaming.log 2>&1"
echo -n "   menunggu query streaming aktif (unduh paket pada run pertama)"
until docker compose exec -T spark-master grep -q STREAMING_DIMULAI /tmp/streaming.log 2>/dev/null; do
  if docker compose exec -T spark-master grep -qE "Exception|Error:" /tmp/streaming.log 2>/dev/null; then
    echo; echo "Job streaming gagal. Log:"; docker compose exec -T spark-master tail -n 40 /tmp/streaming.log
    exit 1
  fi
  echo -n "."; sleep 5
done
echo " aktif"

echo "== 6. Mengirim event ke Kafka (${LAJU} event/detik) =="
python scripts/stream_producer.py "${EVENTS}" --laju "${LAJU}" \
  | docker compose exec -T kafka ${KAFKA_BIN}/kafka-console-producer.sh \
      --bootstrap-server kafka:9092 --topic "${TOPIC}"

echo "== 7. Menunggu job streaming memproses semua event =="
until docker compose exec -T spark-master grep -q STREAMING_SELESAI /tmp/streaming.log 2>/dev/null; do sleep 5; done
docker compose exec -T spark-master grep -E "^batch|STREAMING_SELESAI|dihentikan" /tmp/streaming.log | tail -n 8

echo "== 8. Hasil di Cassandra =="
docker compose exec -T cassandra cqlsh -e "
SELECT COUNT(*) AS baris, SUM(jumlah) AS total_event, SUM(ditangkap) AS total_ditangkap FROM uas.kasus_per_jam;
SELECT * FROM uas.kasus_per_jam WHERE jenis = 'THEFT' LIMIT 5;"

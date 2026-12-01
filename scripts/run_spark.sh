#!/usr/bin/env bash
# Menjalankan job Spark (pembersihan dan analisis) di klaster Spark standalone,
# lalu mengambil CSV kecil hasil analisis ke data/output/.
# Jalankan dari folder proyek-uas setelah scripts/ingest.sh:
#   bash scripts/run_spark.sh            # cleaning + analisis
#   bash scripts/run_spark.sh cleaning   # hanya pembersihan
#   bash scripts/run_spark.sh analisis   # hanya analisis (butuh hasil cleaning)
set -euo pipefail
export MSYS_NO_PATHCONV=1

TAHAP="${1:-semua}"
CSV_HDFS="/user/hadoop/output/csv"

submit() {
  echo "== spark-submit $1 =="
  time docker compose exec -T spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --executor-memory 1g \
    --conf spark.sql.shuffle.partitions=16 \
    --conf spark.hadoop.dfs.replication=1 \
    "/opt/jobs/$1"
}

if [ "${TAHAP}" = "semua" ] || [ "${TAHAP}" = "cleaning" ]; then
  submit cleaning.py
fi

if [ "${TAHAP}" = "semua" ] || [ "${TAHAP}" = "analisis" ]; then
  submit analisis_batch.py

  echo "== Mengambil CSV hasil analisis ke data/output/ =="
  docker compose exec -T namenode mkdir -p /data/output
  for nama in $(docker compose exec -T namenode hdfs dfs -ls -C "${CSV_HDFS}" | xargs -n1 basename); do
    docker compose exec -T namenode rm -f "/data/output/${nama}.csv"
    docker compose exec -T namenode hdfs dfs -getmerge "${CSV_HDFS}/${nama}" "/data/output/${nama}.csv"
    docker compose exec -T namenode rm -f "/data/output/.${nama}.csv.crc"
    echo "  data/output/${nama}.csv"
  done
fi

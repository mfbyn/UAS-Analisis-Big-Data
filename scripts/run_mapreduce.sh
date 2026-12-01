#!/usr/bin/env bash
# Menjalankan job MapReduce (Hadoop Streaming + Python) di YARN:
# jumlah kasus dan persentase penangkapan per Primary Type.
# Jalankan dari folder proyek-uas setelah scripts/ingest.sh:
#   bash scripts/run_mapreduce.sh
set -euo pipefail
export MSYS_NO_PATHCONV=1

INPUT="/user/hadoop/raw/chicago_crimes.csv"
OUTPUT="/user/hadoop/output/mr_arrest_per_jenis"
LOKAL="/data/output/mr_arrest_per_jenis.tsv"   # = data/output/ di host
STREAMING_JAR="/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar"

echo "== Menyalin mapper & reducer ke container resourcemanager =="
docker compose exec -T resourcemanager mkdir -p /tmp/mr
docker compose cp jobs/mapreduce/mapper.py resourcemanager:/tmp/mr/mapper.py
docker compose cp jobs/mapreduce/reducer.py resourcemanager:/tmp/mr/reducer.py

echo "== Menghapus output lama (jika ada) =="
docker compose exec -T namenode hdfs dfs -rm -r -f "${OUTPUT}"

echo "== Menjalankan job Hadoop Streaming di YARN =="
time docker compose exec -T resourcemanager yarn jar "${STREAMING_JAR}" \
  -D mapreduce.job.name="UAS-MR-Arrest-per-Jenis" \
  -D mapreduce.job.reduces=1 \
  -D mapreduce.map.memory.mb=512 \
  -D mapreduce.map.java.opts=-Xmx400m \
  -files /tmp/mr/mapper.py,/tmp/mr/reducer.py \
  -mapper "python mapper.py" \
  -reducer "python reducer.py" \
  -input "${INPUT}" \
  -output "${OUTPUT}"

echo "== Output di HDFS =="
docker compose exec -T namenode hdfs dfs -ls -h "${OUTPUT}"

echo "== Menyalin hasil ke data/output/ =="
docker compose exec -T namenode mkdir -p /data/output
docker compose exec -T namenode rm -f "${LOKAL}"
docker compose exec -T namenode hdfs dfs -getmerge "${OUTPUT}" "${LOKAL}"
# getmerge membuat file checksum .crc tersembunyi; tidak diperlukan
docker compose exec -T namenode rm -f "/data/output/.mr_arrest_per_jenis.tsv.crc"

echo "== Hasil (jenis, total, ditangkap, persen_ditangkap), urut total terbesar =="
sort -t$'\t' -k2,2nr "data/output/mr_arrest_per_jenis.tsv"

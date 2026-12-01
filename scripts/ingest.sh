#!/usr/bin/env bash
# Memuat dataset dari folder data/ ke HDFS.
# Jalankan dari folder proyek-uas setelah `docker compose up -d`:
#   bash scripts/ingest.sh
# Ulangi setiap kali klaster dibuat ulang (data HDFS hilang saat `docker compose down`).
set -euo pipefail

# Git Bash di Windows mengubah path seperti /data menjadi path Windows; matikan konversi itu.
export MSYS_NO_PATHCONV=1

FILE="chicago_crimes.csv"
RAW_DIR="/user/hadoop/raw"

if [ ! -f "data/${FILE}" ]; then
  echo "File data/${FILE} tidak ditemukan. Jalankan skrip dari folder proyek-uas." >&2
  exit 1
fi

echo "== Menunggu NameNode keluar dari safemode =="
docker compose exec -T namenode hdfs dfsadmin -safemode wait

echo "== Membuat folder ${RAW_DIR} =="
docker compose exec -T namenode hdfs dfs -mkdir -p "${RAW_DIR}"

echo "== Mengunggah ${FILE} ke HDFS (beberapa menit untuk ~2,4 GB) =="
time docker compose exec -T namenode hdfs dfs -put -f "/data/${FILE}" "${RAW_DIR}/"

echo "== Isi ${RAW_DIR} =="
docker compose exec -T namenode hdfs dfs -ls -h "${RAW_DIR}"

echo "== Ringkasan blok (fsck) =="
docker compose exec -T namenode hdfs fsck "${RAW_DIR}/${FILE}" -files -blocks | tail -n 20

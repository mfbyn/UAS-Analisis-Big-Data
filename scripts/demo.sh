#!/usr/bin/env bash
# Alur demo untuk video/presentasi: klaster berjalan, data di HDFS, job Spark dieksekusi, dan hasil analisis.
# Setiap bagian berhenti menunggu Enter agar narasi bisa mengikuti. Skrip ini tidak menghapus data.
# Prasyarat: ingest.sh, run_mapreduce.sh, dan run_spark.sh sudah pernah dijalankan (data dan hasil ada di HDFS).
#   bash scripts/demo.sh                 # dengan jeda Enter
#   JEDA=3 bash scripts/demo.sh          # tanpa Enter, jeda 3 detik per bagian
#   STREAMING=0 bash scripts/demo.sh     # lewati bagian bonus Cassandra
set -uo pipefail
export MSYS_NO_PATHCONV=1

JEDA="${JEDA:-}"
STREAMING="${STREAMING:-1}"
hdfs() { docker compose exec -T namenode hdfs dfs "$@" 2>/dev/null; }

bagian() {
  echo
  echo "=================================================================="
  echo "  $1"
  echo "=================================================================="
}

lanjut() {
  if [ -n "${JEDA}" ]; then sleep "${JEDA}"; else read -rp $'\n[Enter] lanjut... ' _; fi
}

bagian "1. Klaster Docker Compose"
docker compose up -d namenode datanode resourcemanager nodemanager spark-master spark-worker
docker compose ps --format "table {{.Service}}\t{{.Image}}\t{{.Status}}"
echo
echo "UI: HDFS http://localhost:9870 · YARN http://localhost:8088 · Spark http://localhost:8080"
lanjut

bagian "2. Data di HDFS"
echo -n "Menunggu NameNode keluar dari safemode"
until docker compose exec -T namenode hdfs dfsadmin -safemode get 2>/dev/null | grep -q OFF; do echo -n "."; sleep 3; done
echo " siap"
echo; echo "\$ hdfs dfs -ls -h /user/hadoop/raw"
hdfs -ls -h /user/hadoop/raw
echo; echo "\$ hdfs dfs -du -s -h /user/hadoop/raw /user/hadoop/clean/crimes /user/hadoop/output"
hdfs -du -s -h /user/hadoop/raw /user/hadoop/clean/crimes /user/hadoop/output
echo; echo "\$ hdfs fsck /user/hadoop/raw/chicago_crimes.csv"
docker compose exec -T namenode hdfs fsck /user/hadoop/raw/chicago_crimes.csv 2>/dev/null \
  | grep -E "Total size|Total blocks|Status"
lanjut

bagian "3. Hasil job MapReduce (jumlah kasus dan % penangkapan per jenis)"
echo "Job dijalankan dengan: bash scripts/run_mapreduce.sh (±3 menit, 18 map + 1 reduce di YARN)"
echo; echo "\$ hdfs dfs -cat /user/hadoop/output/mr_arrest_per_jenis/part-* | sort -t\$'\\t' -k2 -nr | head"
hdfs -cat '/user/hadoop/output/mr_arrest_per_jenis/part-*' | sort -t$'\t' -k2 -nr | head -n 10
lanjut

bagian "4. Data bersih (Parquet, partisi per tahun)"
echo "\$ hdfs dfs -ls /user/hadoop/clean/crimes | tail"
hdfs -ls /user/hadoop/clean/crimes | tail -n 6
lanjut

bagian "5. Menjalankan job Spark: 4 analisis dari Parquet (±2 menit)"
echo "Buka http://localhost:8080 untuk melihat aplikasi Spark berjalan."
bash scripts/run_spark.sh analisis
lanjut

bagian "6. Hasil analisis di HDFS (Parquet) dan contoh isinya"
hdfs -ls /user/hadoop/output
for f in tren_total_tahunan hotspot_community_area domestik_tahunan; do
  echo; echo "--- data/output/${f}.csv (5 baris pertama) ---"
  head -n 6 "data/output/${f}.csv"
done
echo
echo "Grafik: notebooks/visualisasi.ipynb dan docs/gambar/*.png"
lanjut

if [ "${STREAMING}" = "1" ]; then
  bagian "7. (Bonus) Hasil streaming Kafka -> Spark Structured Streaming -> Cassandra"
  docker compose up -d cassandra
  echo -n "Menunggu Cassandra siap"
  until docker compose exec -T cassandra cqlsh -e "DESCRIBE KEYSPACES" >/dev/null 2>&1; do echo -n "."; sleep 5; done
  echo " siap"
  if ! docker compose exec -T cassandra cqlsh -e "
SELECT COUNT(*) AS baris, SUM(jumlah) AS total_event, SUM(ditangkap) AS total_ditangkap FROM uas.kasus_per_jam;
SELECT * FROM uas.kasus_per_jam WHERE jenis = 'THEFT' LIMIT 5;"; then
    echo "Tabel uas.kasus_per_jam belum ada. Jalankan dulu: bash scripts/run_streaming.sh"
  fi
fi

bagian "Demo selesai"

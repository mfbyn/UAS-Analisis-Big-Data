# UAS Analisis Big Data — Pipeline Chicago Crimes dengan Docker, Hadoop, dan Spark

**Kelas 2024C · Kelompok 9** — Prodi S1 Sains Data, FMIPA, Universitas Negeri Surabaya

| Nama | NIM |
|---|---|
| Achmad Baharuddin A | 23031554008 |
| Muhammad Fabyan Putroagung | 23031554029 |
| Akhmad Alviantio | 23031554238 |

Pipeline big data *end-to-end* untuk dataset **Chicago Crimes 2001–sekarang** (8.689.700 baris, 22 kolom, 2,42 GB):
data mentah dimuat ke **HDFS**, diolah dengan **MapReduce (YARN)** dan **Apache Spark** (DataFrame API + Spark SQL),
hasilnya disimpan kembali di HDFS sebagai **Parquet**, lalu divisualisasikan di **Jupyter**.
Jalur lanjutan (bonus): event kejahatan tahun 2025 dialirkan lewat **Kafka**, diagregasi per jendela waktu dengan
**Spark Structured Streaming**, dan disimpan di **Cassandra**.

## Pertanyaan bisnis

1. Bagaimana tren jumlah kejahatan 2001–2025, dan jenis apa yang paling naik/turun?
2. Jam dan hari apa paling rawan, dan apakah polanya berbeda antarjenis kejahatan?
3. Wilayah (Community Area/distrik) mana dengan kejahatan tertinggi, dan bagaimana tingkat penangkapannya? *(Spark SQL)*
4. Bagaimana proporsi kasus kekerasan domestik dari waktu ke waktu, dan pada jenis apa paling banyak? *(Spark SQL)*

## Arsitektur

```
 data/chicago_crimes.csv (host)
            │  scripts/ingest.sh (hdfs dfs -put)
            ▼
┌────────────────────────── Docker Compose (1 jaringan) ──────────────────────────┐
│  HDFS: namenode + datanode ──► /user/hadoop/raw/chicago_crimes.csv               │
│     │                                                                            │
│     ├─► YARN: resourcemanager + nodemanager                                      │
│     │      └─ MapReduce (Hadoop Streaming + Python) ─► /user/hadoop/output/mr_*  │
│     │                                                                            │
│     └─► Spark standalone: spark-master + spark-worker                           │
│            ├─ jobs/cleaning.py        ─► /user/hadoop/clean/crimes (Parquet)     │
│            └─ jobs/analisis_batch.py  ─► /user/hadoop/output/* (Parquet + CSV)   │
│ ·························· jalur lanjutan (bonus) ··································· │
│  scripts/stream_producer.py ─► Kafka (topic kejahatan) ─► Spark Structured       │
│  (event 2025, JSON Lines)        Streaming (window 1 jam × jenis) ─► Cassandra    │
└──────────────────────────────────────────────────────────────────────────────────┘
            │  hdfs dfs -getmerge
            ▼
 data/output/*.csv ──► notebooks/visualisasi.ipynb ──► docs/gambar/*.png
```

| Komponen | Image | UI |
|---|---|---|
| HDFS NameNode, DataNode | `apache/hadoop:3.4.2` | http://localhost:9870 |
| YARN ResourceManager, NodeManager | `apache/hadoop:3.4.2` | http://localhost:8088 |
| Spark master, worker | `spark:3.5.9-python3` | http://localhost:8080 (worker: 8081) |
| Kafka (KRaft, bonus) | `apache/kafka:4.3.1` | — |
| Cassandra (bonus) | `cassandra:5.0` | port CQL 9042 |

## Prasyarat

- Docker Desktop (Windows/macOS) atau Docker Engine + Compose plugin (Linux), **memori Docker ≥ 6 GB**
  untuk jalur wajib dan **±10 GB** bila jalur streaming (Kafka + Cassandra) ikut dijalankan.
  Di Windows (WSL2) batas memori diatur di `%USERPROFILE%\.wslconfig` (`[wsl2]` / `memory=10GB`), lalu `wsl --shutdown`
  dan buka ulang Docker Desktop. Alternatif tanpa menambah memori: `docker compose stop resourcemanager nodemanager`
  selama streaming.
- Koneksi internet saat pertama kali menjalankan streaming (mengunduh paket Kafka & Cassandra connector untuk Spark)
- Ruang disk kosong ±10 GB (dataset 2,4 GB + image ±2–3 GB + salinan di HDFS)
- Bash untuk menjalankan skrip (`scripts/*.sh`): Git Bash di Windows, terminal biasa di Linux/macOS
- Opsional untuk visualisasi: Python 3 dengan `pandas`, `matplotlib`, `seaborn`, `jupyter`

## Dataset

Dataset mentah **tidak disertakan** di repositori (2,4 GB). Unduh dari Chicago Data Portal:

1. Buka https://data.cityofchicago.org/Public-Safety/Crimes-2001-to-Present/ijzp-q8t2
2. *Export* → CSV.
3. Simpan sebagai **`data/chicago_crimes.csv`**.

Versi yang dipakai proyek ini diunduh pada 1 Desember 2026 (8.689.700 baris, data s.d. 22 November 2026).
Kamus data dan profil lengkap: [`docs/kamus_data.md`](docs/kamus_data.md).

## Menjalankan ulang proyek

Jalankan semua perintah dari folder proyek ini.

```bash
# 1. Jalankan klaster (6 container) dan cek statusnya
docker compose up -d
docker compose ps

# 2. (Opsional) Uji YARN dengan contoh MapReduce bawaan
docker compose exec resourcemanager yarn jar \
  /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.2.jar pi 10 15

# 3. Muat dataset ke HDFS                                  (±3 menit)
bash scripts/ingest.sh

# 4. Job MapReduce: jumlah kasus & % penangkapan per jenis  (±3 menit)
bash scripts/run_mapreduce.sh

# 5. Job Spark: pembersihan lalu 4 analisis                 (±4 + ±2 menit)
bash scripts/run_spark.sh            # atau: run_spark.sh cleaning | analisis

# 6. (Opsional) Profil data mentah untuk kamus data         (±4 menit)
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/profil_data.py

# 7. Visualisasi (di host)
jupyter nbconvert --to notebook --execute --inplace notebooks/visualisasi.ipynb

# 8. (Bonus) Streaming: Kafka → Spark Structured Streaming → Cassandra
#    (pengiriman event ±2 menit, ditambah start Cassandra, ekspor event, dan 60 dtk tunggu akhir)
bash scripts/run_streaming.sh        # laju default 2000 event/detik; ubah dengan LAJU=5000

# 9. Alur demo (video/presentasi): klaster, HDFS, MapReduce, job Spark, hasil, Cassandra
bash scripts/demo.sh                 # berhenti menunggu Enter tiap bagian; JEDA=3 untuk otomatis
```

Durasi diukur pada laptop 16 GB RAM dengan memori Docker ±7,4–10 GB.

Mematikan klaster: `docker compose stop` (data HDFS tetap ada).
`docker compose down` **menghapus data HDFS** — setelahnya ulangi langkah 3–5.

## Struktur folder

```
proyek-uas/
├── docker-compose.yml        # 4 service Hadoop + 2 service Spark
├── config                    # konfigurasi Hadoop (env var → *-site.xml)
├── data/
│   ├── chicago_crimes.csv    # dataset mentah (tidak ada di repo, unduh sendiri)
│   ├── community_areas.csv   # nomor → nama 77 Community Area
│   ├── output/               # hasil kecil dari HDFS (CSV/TSV) untuk visualisasi
│   └── events/               # event JSON Lines 2025 untuk streaming (dibuat skrip, tidak ada di repo)
├── cassandra/schema.cql      # keyspace uas + tabel kasus_per_jam
├── jobs/
│   ├── mapreduce/            # mapper.py, reducer.py (Hadoop Streaming)
│   ├── profil_data.py        # profil data mentah
│   ├── cleaning.py           # CSV → Parquet bersih (partisi per tahun)
│   ├── analisis_batch.py     # 4 analisis (DataFrame API + Spark SQL)
│   ├── export_events.py      # Parquet 2025 → event JSON Lines
│   └── streaming.py          # Kafka → window 1 jam × jenis → Cassandra
├── scripts/                  # ingest.sh, run_mapreduce.sh, run_spark.sh,
│                             # run_streaming.sh, stream_producer.py
├── notebooks/visualisasi.ipynb
└── docs/                     # kamus_data.md, gambar/*.png, laporan
```

## Hasil di HDFS

| Path HDFS | Isi |
|---|---|
| `/user/hadoop/raw/chicago_crimes.csv` | Data mentah |
| `/user/hadoop/clean/crimes/year=*/` | Data bersih, Parquet (367 MB), partisi per tahun |
| `/user/hadoop/output/mr_arrest_per_jenis` | Output MapReduce (teks) |
| `/user/hadoop/output/{tren_total_tahunan, tren_tahunan_per_jenis, perubahan_jenis, pola_jam_hari, pola_jam_per_jenis, hotspot_community_area, hotspot_distrik, domestik_tahunan, domestik_per_jenis}` | Hasil analisis, Parquet |
| `/user/hadoop/output/csv/*` | Salinan CSV kecil untuk visualisasi |

## Ringkasan temuan

- Kejahatan turun **±51%** (485.981 kasus pada 2001 → 238.276 pada 2025); 2020 turun 18,6% saat pandemi.
- Hari kerja memuncak pukul 12.00, akhir pekan bergeser ke malam; THEFT memuncak siang, BATTERY dan CRIMINAL DAMAGE pukul 22.00.
- 5 dari 77 Community Area menyumbang **19,3%** kasus; Austin (25) tertinggi (6,1%).
- Proporsi kasus domestik naik dari ±16% ke puncak **22,9% (2021)**; BATTERY = 55,8% kasus domestik.
- Hanya **24,9%** kasus berujung penangkapan; hampir 100% untuk narkotika/prostitusi, <11% untuk pencurian dan pembobolan.

Detail dan grafik: `notebooks/visualisasi.ipynb` dan `docs/gambar/`.

## Jalur streaming (bonus): Kafka → Spark Structured Streaming → Cassandra

| Tahap | Rincian |
|---|---|
| Sumber event | 238.276 kejadian tahun 2025 dari Parquet bersih (`jobs/export_events.py`), JSON Lines berurut waktu dengan field `id, waktu, jenis, distrik, arrest, domestic` |
| Producer | `scripts/stream_producer.py` mengirim event bertahap (default 2.000 event/detik, ±2 menit) ke `kafka-console-producer` |
| Kafka | Topic `kejahatan`, 3 partisi, mode KRaft (tanpa ZooKeeper) |
| Spark Structured Streaming | `jobs/streaming.py`: `from_json` → watermark 1 hari → `window(waktu, 1 jam) × jenis` → jumlah kasus & jumlah ditangkap; `outputMode("update")`, trigger 5 detik, maks. 20.000 event per batch, checkpoint di HDFS |
| Cassandra | `uas.kasus_per_jam`, `PRIMARY KEY ((jenis), waktu_mulai)` urut waktu menurun — sesuai pola kueri "tren per jam untuk satu jenis"; upsert sehingga pembaruan ringkasan tidak menimbulkan duplikat |

Hasil run (1 Desember 2026): 24 micro-batch berisi data memproses **238.276 event** menjadi **81.958 baris** ringkasan di Cassandra.
Validasi: `SUM(jumlah)` = 238.276 dan `SUM(ditangkap)` = 38.490, sama persis dengan isi file event.
Contoh kueri:

```sql
SELECT * FROM uas.kasus_per_jam WHERE jenis = 'THEFT' LIMIT 5;
```

## Kendala yang ditemui dan solusinya

| Gejala | Penyebab | Solusi |
|---|---|---|
| Job MapReduce gagal: `Could not find or load main class ...MRAppMaster` | Docker Compose mengganti `$HADOOP_HOME` di file `config` dengan string kosong | Tulis `$$HADOOP_HOME` di `config` agar diteruskan apa adanya ke container |
| Tidak ada Python 3 / `javac` di image Hadoop | Image `apache/hadoop:3.4.2` (CentOS 7) hanya punya Python 2.7 dan Java runtime | MapReduce ditulis dengan Hadoop Streaming; mapper/reducer kompatibel Python 2.7 dan 3 |
| Path `/data/...` berubah jadi path Windows di Git Bash | Konversi path otomatis MSYS | `export MSYS_NO_PATHCONV=1` di setiap skrip |
| File hasil Spark ber-replikasi 3 (peringatan *under-replicated*) | Container Spark tidak membaca `dfs.replication=1` milik Hadoop | `--conf spark.hadoop.dfs.replication=1` di `run_spark.sh` |
| Seluruh isi HDFS hilang setiap container di-restart; DataNode mati dengan `Incompatible clusterIDs` | Panduan memakai `ENSURE_NAMENODE_DIR=/tmp/hadoop-root/...`, padahal NameNode berjalan sebagai user `hadoop` (`/tmp/hadoop-hadoop/...`), sehingga NameNode di-format ulang setiap start | `ENSURE_NAMENODE_DIR: /tmp/hadoop-hadoop/dfs/name`; diuji: data tetap ada setelah `stop`/`start` |
| `cqlsh` gagal terhubung walaupun `nodetool status` sudah `UN` | Port CQL 9042 baru siap beberapa detik setelah node berstatus UN | `run_streaming.sh` menunggu sampai `cqlsh -e "DESCRIBE KEYSPACES"` berhasil |

## Sumber dan lisensi data

City of Chicago, *Crimes - 2001 to Present*, Chicago Data Portal —
https://data.cityofchicago.org/Public-Safety/Crimes-2001-to-Present/ijzp-q8t2 (diunduh 1 Desember 2026).
Digunakan sesuai *Terms of Use* Chicago Data Portal. Alamat hanya sampai tingkat blok dan koordinat sudah digeser oleh penerbit,
sehingga data tidak memuat informasi pribadi.

Konfigurasi klaster diadaptasi dari *Instruksi Proyek UAS Analisis Big Data* (Prodi S1 Sains Data UNESA).

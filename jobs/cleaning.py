"""Pembersihan data Chicago Crimes: CSV mentah di HDFS -> Parquet bersih (dipartisi per tahun).

Input : hdfs://namenode:8020/user/hadoop/raw/chicago_crimes.csv
Output: hdfs://namenode:8020/user/hadoop/clean/crimes   (Parquet, partitionBy year)

Jalankan lewat scripts/run_spark.sh.
"""
from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"
RAW = f"{HDFS}/raw/chicago_crimes.csv"
CLEAN = f"{HDFS}/clean/crimes"

# Batas wajar (lihat docs/kamus_data.md)
LAT_MIN, LAT_MAX = 41.6, 42.1
LON_MIN, LON_MAX = -87.95, -87.5
NAMA_GANDA = {"CRIM SEXUAL ASSAULT": "CRIMINAL SEXUAL ASSAULT"}
# 22 distrik polisi CPD yang aktif; nilai lain (21, 31, 61) sangat jarang/tidak dipakai lagi
DISTRIK_AKTIF = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 14, 15, 16, 17, 18, 19, 20, 22, 24, 25]
NAMA_HARI = ["Minggu", "Senin", "Selasa", "Rabu", "Kamis", "Jumat", "Sabtu"]  # dayofweek 1..7

spark = SparkSession.builder.appName("UAS-Cleaning").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Baca mentah (semua string) dan ganti nama kolom ke snake_case
raw = spark.read.option("header", True).csv(RAW)
raw = raw.toDF(*[c.strip().lower().replace(" ", "_") for c in raw.columns])
n_mentah = raw.count()

# 2. Duplikat
dedup = raw.dropDuplicates(["id"])

# 3. Tipe data + kolom turunan waktu
ts = F.to_timestamp("date", "MM/dd/yyyy hh:mm:ss a")
lat, lon = F.col("latitude").cast("double"), F.col("longitude").cast("double")
ca, ward = F.col("community_area").cast("int"), F.col("ward").cast("int")
distrik = F.col("district").cast("int")
distrik_wajar = distrik.isin(DISTRIK_AKTIF)
jenis = F.upper(F.trim("primary_type"))
lokasi = F.upper(F.trim("location_description"))

koordinat_wajar = lat.between(LAT_MIN, LAT_MAX) & lon.between(LON_MIN, LON_MAX)
ca_wajar = ca.between(1, 77)
ward_wajar = ward.between(1, 50)

hari_map = F.create_map(*[x for i, h in enumerate(NAMA_HARI, start=1) for x in (F.lit(i), F.lit(h))])
ganda_map = F.create_map(*[x for k, v in NAMA_GANDA.items() for x in (F.lit(k), F.lit(v))])

bersih = (dedup
    .withColumn("waktu", ts)
    .filter(F.col("waktu").isNotNull())
    .select(
        F.col("id").cast("long").alias("id"),
        F.col("case_number"),
        F.col("waktu"),
        F.to_date("waktu").alias("tanggal"),
        F.year("waktu").alias("year"),
        F.month("waktu").alias("bulan"),
        F.hour("waktu").alias("jam"),
        # hari_ke: 1=Senin ... 7=Minggu (urutan Indonesia)
        (((F.dayofweek("waktu") + 5) % 7) + 1).alias("hari_ke"),
        hari_map[F.dayofweek("waktu")].alias("hari"),
        F.col("block"),
        F.col("iucr"),
        F.coalesce(ganda_map[jenis], jenis).alias("primary_type"),
        F.upper(F.trim("description")).alias("description"),
        F.when(lokasi.isNull() | (lokasi == ""), F.lit("UNKNOWN")).otherwise(lokasi)
            .alias("location_description"),
        (F.lower("arrest") == "true").alias("arrest"),
        (F.lower("domestic") == "true").alias("domestic"),
        F.col("beat"),
        F.when(distrik_wajar, distrik).alias("district"),
        F.when(ward_wajar, ward).alias("ward"),
        F.when(ca_wajar, ca).alias("community_area"),
        F.col("fbi_code"),
        F.when(koordinat_wajar, lat).alias("latitude"),
        F.when(koordinat_wajar, lon).alias("longitude"),
        F.to_timestamp("updated_on", "MM/dd/yyyy hh:mm:ss a").alias("updated_on"),
    ))

# 4. Statistik pembersihan (untuk laporan) dihitung dari data sebelum & sesudah aturan
stat = dedup.agg(
    F.count("*").alias("setelah_dedup"),
    F.sum(F.when(ts.isNull(), 1).otherwise(0)).alias("date_gagal_parse"),
    F.sum(F.when(jenis.isin(list(NAMA_GANDA)), 1).otherwise(0)).alias("jenis_digabung"),
    F.sum(F.when(lokasi.isNull() | (lokasi == ""), 1).otherwise(0)).alias("lokasi_diisi_unknown"),
    F.sum(F.when(lat.isNotNull() & ~koordinat_wajar, 1).otherwise(0)).alias("koordinat_tidak_wajar"),
    F.sum(F.when(ca.isNotNull() & ~ca_wajar, 1).otherwise(0)).alias("community_area_tidak_wajar"),
    F.sum(F.when(ward.isNotNull() & ~ward_wajar, 1).otherwise(0)).alias("ward_tidak_wajar"),
    F.sum(F.when(distrik.isNotNull() & ~distrik_wajar, 1).otherwise(0)).alias("distrik_tidak_wajar"),
).first()

# 5. Simpan Parquet, satu folder per tahun
(bersih.repartition("year")
    .write.mode("overwrite").partitionBy("year").parquet(CLEAN))

hasil = spark.read.parquet(CLEAN)
n_bersih = hasil.count()

print("=" * 70)
print(f"Baris mentah                     : {n_mentah:,}")
print(f"Duplikat ID dibuang              : {n_mentah - stat['setelah_dedup']:,}")
print(f"Date gagal di-parse (dibuang)    : {stat['date_gagal_parse']:,}")
print(f"Primary Type digabung (ganda)    : {stat['jenis_digabung']:,}")
print(f"Location Description -> UNKNOWN  : {stat['lokasi_diisi_unknown']:,}")
print(f"Koordinat tidak wajar -> null    : {stat['koordinat_tidak_wajar']:,}")
print(f"Community Area tidak wajar -> null: {stat['community_area_tidak_wajar']:,}")
print(f"Ward tidak wajar -> null         : {stat['ward_tidak_wajar']:,}")
print(f"District tidak aktif -> null     : {stat['distrik_tidak_wajar']:,}")
print(f"Baris bersih                     : {n_bersih:,}")
print(f"Jumlah Primary Type              : {hasil.select('primary_type').distinct().count()}")
print("=" * 70)
hasil.printSchema()
hasil.show(3, truncate=False)

spark.stop()

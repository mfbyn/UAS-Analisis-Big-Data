"""Profil dataset mentah Chicago Crimes di HDFS (untuk kamus data / laporan bagian 2).

Jalankan:
  docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/profil_data.py
"""
from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"
PATH = f"{HDFS}/raw/chicago_crimes.csv"

spark = SparkSession.builder.appName("UAS-Profil-Data").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Semua kolom dibaca sebagai string agar profil mencerminkan data mentah apa adanya.
df = spark.read.option("header", True).csv(PATH).cache()
kolom = df.columns

# Ukuran file mentah di HDFS
fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
    spark._jvm.java.net.URI(HDFS), spark._jsc.hadoopConfiguration())
ukuran = fs.getFileStatus(spark._jvm.org.apache.hadoop.fs.Path(PATH)).getLen()

n = df.count()
print("=" * 70)
print(f"Jumlah baris : {n:,}")
print(f"Jumlah kolom : {len(kolom)}")
print(f"Ukuran file  : {ukuran:,} byte ({ukuran / 1e9:.2f} GB / {ukuran / 2**30:.2f} GiB)")

# Nilai kosong (null atau string kosong) dan perkiraan jumlah nilai unik per kolom
agg = df.agg(
    *[F.sum(F.when(F.col(f"`{c}`").isNull() | (F.trim(F.col(f"`{c}`")) == ""), 1)
            .otherwise(0)).alias(f"null__{c}") for c in kolom],
    *[F.approx_count_distinct(F.col(f"`{c}`")).alias(f"uniq__{c}") for c in kolom],
).first().asDict()

contoh = df.dropna().first().asDict()

print("=" * 70)
print(f"{'kolom':<22}{'kosong':>12}{'% kosong':>10}{'~unik':>12}  contoh")
for c in kolom:
    k = agg[f"null__{c}"]
    print(f"{c:<22}{k:>12,}{100 * k / n:>9.2f}%{agg[f'uniq__{c}']:>12,}  {contoh.get(c)}")

# Duplikat
print("=" * 70)
dup_id = n - df.select("ID").distinct().count()
print(f"Duplikat ID          : {dup_id:,}")
print(f"Duplikat baris penuh : {n - df.distinct().count():,}")

# Rentang waktu
ts = F.to_timestamp("Date", "MM/dd/yyyy hh:mm:ss a")
w = df.select(ts.alias("t")).agg(
    F.min("t").alias("min"), F.max("t").alias("max"),
    F.sum(F.when(F.col("t").isNull(), 1).otherwise(0)).alias("gagal_parse")).first()
print(f"Rentang Date         : {w['min']}  s.d.  {w['max']}")
print(f"Date gagal di-parse  : {w['gagal_parse']:,}")

# Nilai tidak wajar: koordinat di luar kotak kota Chicago (kira-kira)
lat, lon = F.col("Latitude").cast("double"), F.col("Longitude").cast("double")
luar = df.filter(lat.isNotNull() & ~(lat.between(41.6, 42.1) & lon.between(-87.95, -87.5))).count()
print(f"Koordinat di luar Chicago : {luar:,}")

# Distribusi ringkas beberapa kolom kategori
print("=" * 70)
for c in ["Primary Type", "Arrest", "Domestic", "Year"]:
    print(f"-- {c} (10 teratas) --")
    df.groupBy(f"`{c}`").count().orderBy(F.desc("count")).show(10, truncate=False)

spark.stop()

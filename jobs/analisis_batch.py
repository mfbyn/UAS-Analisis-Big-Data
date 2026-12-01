"""Analisis batch Chicago Crimes: 4 pertanyaan bisnis (2 dengan DataFrame API, 2 dengan Spark SQL).

Input : hdfs://namenode:8020/user/hadoop/clean/crimes          (Parquet hasil cleaning.py)
Output: hdfs://namenode:8020/user/hadoop/output/<nama>         (Parquet)
        hdfs://namenode:8020/user/hadoop/output/csv/<nama>     (CSV kecil untuk visualisasi)

Jalankan lewat scripts/run_spark.sh.
"""
from pyspark.sql import SparkSession, Window, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"
CLEAN = f"{HDFS}/clean/crimes"
OUT = f"{HDFS}/output"

TAHUN_AKHIR_PENUH = 2025          # 2026 belum setahun penuh -> tidak dipakai untuk tren
AWAL, AKHIR = (2001, 2005), (2021, 2025)
TOP_JENIS = 5

spark = SparkSession.builder.appName("UAS-Analisis-Batch").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(CLEAN).cache()
df.createOrReplaceTempView("crimes")
print(f"Baris data bersih: {df.count():,}")


def simpan(hasil, nama, csv=True, tampil=15):
    """Simpan hasil sebagai Parquet (wajib) dan CSV satu file (untuk visualisasi)."""
    hasil.write.mode("overwrite").parquet(f"{OUT}/{nama}")
    if csv:
        (hasil.coalesce(1).write.mode("overwrite").option("header", True)
            .csv(f"{OUT}/csv/{nama}"))
    print(f"\n### {nama}")
    hasil.show(tampil, truncate=False)


# ---------------------------------------------------------------------------
# Pertanyaan 1 (DataFrame API)
# Bagaimana tren jumlah kejahatan 2001-2025, dan jenis apa yang paling naik/turun?
# ---------------------------------------------------------------------------
penuh = df.filter(F.col("year") <= TAHUN_AKHIR_PENUH)

tren_total = (penuh.groupBy("year").count().withColumnRenamed("count", "jumlah")
    .withColumn("perubahan_persen",
                F.round(100 * (F.col("jumlah") / F.lag("jumlah").over(Window.orderBy("year")) - 1), 2))
    .orderBy("year"))
simpan(tren_total, "tren_total_tahunan", tampil=30)

tren_jenis = (penuh.groupBy("year", "primary_type").count()
    .withColumnRenamed("count", "jumlah").orderBy("year", F.desc("jumlah")))
simpan(tren_jenis, "tren_tahunan_per_jenis", tampil=10)


def rata_periode(a, b, nama):
    return (penuh.filter(F.col("year").between(a, b))
        .groupBy("primary_type").count()
        .select("primary_type", F.round(F.col("count") / (b - a + 1), 1).alias(nama)))


perubahan = (rata_periode(*AWAL, "rata_2001_2005")
    .join(rata_periode(*AKHIR, "rata_2021_2025"), "primary_type", "full")
    .fillna(0)
    .filter((F.col("rata_2001_2005") >= 100) | (F.col("rata_2021_2025") >= 100))  # abaikan jenis sangat jarang
    # Jenis yang dulu hampir tidak ada (mis. CONCEALED CARRY, berlaku sejak 2014) diberi label
    # "kategori baru" dan tidak dihitung persen perubahannya agar tidak menyesatkan.
    .withColumn("keterangan",
                F.when(F.col("rata_2001_2005") < 100, F.lit("kategori baru")).otherwise(F.lit("")))
    .withColumn("perubahan_persen",
                F.when(F.col("rata_2001_2005") >= 100,
                       F.round(100 * (F.col("rata_2021_2025") / F.col("rata_2001_2005") - 1), 1)))
    .orderBy(F.col("perubahan_persen").asc_nulls_last()))
simpan(perubahan, "perubahan_jenis", tampil=40)

# ---------------------------------------------------------------------------
# Pertanyaan 2 (DataFrame API)
# Jam dan hari apa paling rawan, dan apakah polanya berbeda antarjenis?
# ---------------------------------------------------------------------------
# Kejadian yang tercatat tepat 00:00:00 kemungkinan besar tidak memiliki jam kejadian
# (hanya tanggal), sehingga dikecualikan dari analisis pola jam.
tepat_tengah_malam = (F.col("jam") == 0) & (F.minute("waktu") == 0) & (F.second("waktu") == 0)
n_tengah_malam = df.filter(tepat_tengah_malam).count()
print(f"\nKejadian tepat 00:00:00 dikecualikan dari pola jam: {n_tengah_malam:,} "
      f"({100 * n_tengah_malam / df.count():.2f}%)")
df_jam = df.filter(~tepat_tengah_malam)

jam_hari = (df_jam.groupBy("hari_ke", "hari", "jam").count()
    .withColumnRenamed("count", "jumlah").orderBy("hari_ke", "jam"))
simpan(jam_hari, "pola_jam_hari", tampil=10)

top = [r["primary_type"] for r in
       df.groupBy("primary_type").count().orderBy(F.desc("count")).limit(TOP_JENIS).collect()]
jam_jenis = (df_jam.filter(F.col("primary_type").isin(top))
    .groupBy("primary_type", "jam").count().withColumnRenamed("count", "jumlah")
    .withColumn("persen_dalam_jenis",
                F.round(100 * F.col("jumlah") / F.sum("jumlah").over(Window.partitionBy("primary_type")), 2))
    .orderBy("primary_type", "jam"))
simpan(jam_jenis, "pola_jam_per_jenis", tampil=10)

print("\nJam puncak per jenis (top-5):")
w_puncak = Window.partitionBy("primary_type").orderBy(F.desc("jumlah"))
jam_jenis.withColumn("r", F.row_number().over(w_puncak)).filter("r = 1").drop("r").show(truncate=False)

# ---------------------------------------------------------------------------
# Pertanyaan 3 (Spark SQL)
# Wilayah mana dengan kejahatan tertinggi, dan bagaimana tingkat penangkapannya?
# ---------------------------------------------------------------------------
hotspot_ca = spark.sql("""
    SELECT community_area,
           COUNT(*)                                        AS jumlah,
           SUM(CAST(arrest AS INT))                        AS ditangkap,
           ROUND(100 * AVG(CAST(arrest AS INT)), 2)        AS arrest_rate,
           ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS persen_dari_total,
           RANK() OVER (ORDER BY COUNT(*) DESC)            AS peringkat
    FROM crimes
    WHERE community_area IS NOT NULL
    GROUP BY community_area
    ORDER BY peringkat
""")
simpan(hotspot_ca, "hotspot_community_area")

hotspot_distrik = spark.sql("""
    SELECT district,
           COUNT(*)                                        AS jumlah,
           SUM(CAST(arrest AS INT))                        AS ditangkap,
           ROUND(100 * AVG(CAST(arrest AS INT)), 2)        AS arrest_rate,
           RANK() OVER (ORDER BY COUNT(*) DESC)            AS peringkat
    FROM crimes
    WHERE district IS NOT NULL
    GROUP BY district
    ORDER BY peringkat
""")
simpan(hotspot_distrik, "hotspot_distrik", tampil=30)

# ---------------------------------------------------------------------------
# Pertanyaan 4 (Spark SQL)
# Bagaimana proporsi kasus domestik dari waktu ke waktu, dan pada jenis apa paling banyak?
# ---------------------------------------------------------------------------
domestik_tahunan = spark.sql(f"""
    SELECT year,
           COUNT(*)                                   AS jumlah,
           SUM(CAST(domestic AS INT))                 AS domestik,
           ROUND(100 * AVG(CAST(domestic AS INT)), 2) AS persen_domestik
    FROM crimes
    WHERE year <= {TAHUN_AKHIR_PENUH}
    GROUP BY year
    ORDER BY year
""")
simpan(domestik_tahunan, "domestik_tahunan", tampil=30)

domestik_jenis = spark.sql("""
    SELECT primary_type,
           SUM(CAST(domestic AS INT))                                  AS domestik,
           COUNT(*)                                                    AS jumlah,
           ROUND(100 * AVG(CAST(domestic AS INT)), 2)                  AS persen_domestik_dalam_jenis,
           ROUND(100 * SUM(CAST(domestic AS INT))
                 / SUM(SUM(CAST(domestic AS INT))) OVER (), 2)         AS persen_dari_semua_domestik
    FROM crimes
    GROUP BY primary_type
    HAVING SUM(CAST(domestic AS INT)) > 0
    ORDER BY domestik DESC
""")
simpan(domestik_jenis, "domestik_per_jenis")

spark.stop()

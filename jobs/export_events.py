"""Ekspor kejadian tahun 2025 dari Parquet bersih menjadi event JSON Lines untuk jalur streaming.

Input : hdfs://namenode:8020/user/hadoop/clean/crimes (partisi year=2025)
Output: hdfs://namenode:8020/user/hadoop/events/kejahatan_2025 (JSON Lines, satu file, urut waktu)

Jalankan lewat scripts/run_streaming.sh.
"""
from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"
TAHUN = 2025

spark = SparkSession.builder.appName("UAS-Export-Events").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

event = (spark.read.parquet(f"{HDFS}/clean/crimes")
         .filter(F.col("year") == TAHUN)
         .select(F.col("id"),
                 F.date_format("waktu", "yyyy-MM-dd'T'HH:mm:ss").alias("waktu"),
                 F.col("primary_type").alias("jenis"),
                 F.col("district").alias("distrik"),
                 F.col("arrest"),
                 F.col("domestic"))
         .orderBy("waktu", "id"))

event.coalesce(1).write.mode("overwrite").json(f"{HDFS}/events/kejahatan_{TAHUN}")
print(f"Event {TAHUN} diekspor: {event.count():,}")
spark.stop()

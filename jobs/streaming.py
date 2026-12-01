"""Spark Structured Streaming: Kafka -> agregasi per jendela 1 jam x jenis -> Cassandra.

Sumber : topic Kafka "kejahatan" (event JSON: id, waktu, jenis, distrik, arrest, domestic)
Tujuan : Cassandra uas.kasus_per_jam (jenis, waktu_mulai, jumlah, ditangkap)
Basis  : contoh jobs/streaming.py pada Panduan UAS ABD bagian 7.

Job berhenti sendiri bila tidak ada event baru selama IDLE_DETIK setelah event pertama diterima,
agar skrip demo dapat selesai dan diulang. Jalankan lewat scripts/run_streaming.sh.
"""
import os
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import BooleanType, IntegerType, LongType, StringType, StructType, TimestampType

TOPIC = "kejahatan"
CHECKPOINT = "hdfs://namenode:8020/user/hadoop/checkpoint/streaming"
IDLE_DETIK = int(os.environ.get("IDLE_DETIK", "60"))

skema = (StructType()
         .add("id", LongType())
         .add("waktu", TimestampType())
         .add("jenis", StringType())
         .add("distrik", IntegerType())
         .add("arrest", BooleanType())
         .add("domestic", BooleanType()))

spark = (SparkSession.builder.appName("UAS-Streaming")
         .config("spark.cassandra.connection.host", "cassandra")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

mentah = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:9092")
          .option("subscribe", TOPIC)
          .option("startingOffsets", "earliest")
          .option("maxOffsetsPerTrigger", 20000)   # proses bertahap agar terlihat sebagai aliran
          .load())

event = (mentah.select(F.from_json(F.col("value").cast("string"), skema).alias("e"))
         .select("e.*")
         .filter(F.col("waktu").isNotNull() & F.col("jenis").isNotNull()))

# Event dikirim berurutan waktu; watermark 1 hari memberi toleransi data terlambat.
per_jam = (event.withWatermark("waktu", "1 day")
           .groupBy(F.window("waktu", "1 hour"), "jenis")
           .agg(F.count("*").alias("jumlah"),
                F.sum(F.col("arrest").cast("int")).cast("long").alias("ditangkap"))
           .select("jenis", F.col("window.start").alias("waktu_mulai"), "jumlah", "ditangkap"))


def simpan_ke_cassandra(batch_df, batch_id):
    (batch_df.write.format("org.apache.spark.sql.cassandra")
     .mode("append")
     .options(keyspace="uas", table="kasus_per_jam")
     .save())


kueri = (per_jam.writeStream.outputMode("update")
         .foreachBatch(simpan_ke_cassandra)
         .option("checkpointLocation", CHECKPOINT)
         .trigger(processingTime="5 seconds")
         .start())
print("STREAMING_DIMULAI", flush=True)

total, batch_terakhir, terakhir_ada_data = 0, -1, None
while kueri.isActive:
    time.sleep(5)
    for prog in kueri.recentProgress:
        if prog["batchId"] <= batch_terakhir:
            continue
        batch_terakhir = prog["batchId"]
        n = prog.get("numInputRows", 0)
        if n > 0:
            total += n
            terakhir_ada_data = time.time()
            print(f"batch {prog['batchId']}: {n:,} event "
                  f"({prog.get('processedRowsPerSecond', 0):,.0f} event/dtk), total {total:,}", flush=True)
    if terakhir_ada_data and time.time() - terakhir_ada_data > IDLE_DETIK:
        print(f"Tidak ada event baru selama {IDLE_DETIK} detik; job dihentikan.", flush=True)
        kueri.stop()

print(f"STREAMING_SELESAI total event diproses: {total:,}", flush=True)
spark.stop()

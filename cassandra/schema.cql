-- Skema Cassandra untuk hasil Spark Structured Streaming.
-- Pola kueri utama: "tren jumlah kasus per jam untuk satu jenis kejahatan, terbaru lebih dulu",
-- sehingga jenis menjadi partition key dan waktu_mulai menjadi clustering key (urut menurun).
-- Cassandra menimpa baris dengan kunci sama (upsert): ringkasan yang terus diperbarui tidak menimbulkan duplikat.

CREATE KEYSPACE IF NOT EXISTS uas
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS uas.kasus_per_jam (
  jenis       text,
  waktu_mulai timestamp,
  jumlah      bigint,
  ditangkap   bigint,
  PRIMARY KEY ((jenis), waktu_mulai)
) WITH CLUSTERING ORDER BY (waktu_mulai DESC);

-- Kosongkan hasil run sebelumnya agar setiap run dapat diulang dari awal
TRUNCATE uas.kasus_per_jam;

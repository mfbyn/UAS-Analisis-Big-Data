"""Producer event bertahap: membaca file JSON Lines dan mengirimkannya ke stdout dengan laju tertentu.

Output dialirkan ke kafka-console-producer di container Kafka (tanpa perlu library Kafka di host):
  python scripts/stream_producer.py data/events/events_2025.jsonl --laju 2000 \
    | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server kafka:9092 --topic kejahatan

Progres ditulis ke stderr agar tidak tercampur dengan event.
"""
import argparse
import sys
import time

ap = argparse.ArgumentParser()
ap.add_argument("file", help="file JSON Lines (satu event per baris)")
ap.add_argument("--laju", type=int, default=2000, help="event per detik (default 2000)")
ap.add_argument("--batas", type=int, default=0, help="jumlah event maksimum (0 = semua)")
args = ap.parse_args()

out = sys.stdout.buffer          # tulis byte dengan '\n' (bukan '\r\n' di Windows)
per_tick = max(1, args.laju // 10)  # kirim per 0,1 detik
terkirim, mulai = 0, time.time()

with open(args.file, "rb") as f:
    for baris in f:
        baris = baris.strip()
        if not baris:
            continue
        out.write(baris + b"\n")
        terkirim += 1
        if terkirim % per_tick == 0:
            out.flush()
            target = mulai + terkirim / args.laju
            jeda = target - time.time()
            if jeda > 0:
                time.sleep(jeda)
        if terkirim % (args.laju * 10) == 0:
            sys.stderr.write(f"  terkirim {terkirim:,} event ({time.time() - mulai:.0f} dtk)\n")
        if args.batas and terkirim >= args.batas:
            break

out.flush()
sys.stderr.write(f"Selesai: {terkirim:,} event dalam {time.time() - mulai:.1f} detik\n")

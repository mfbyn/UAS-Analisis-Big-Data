#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Mapper Hadoop Streaming: jumlah kasus & penangkapan per Primary Type.

Input : baris CSV mentah Chicago Crimes (22 kolom, bisa berisi koma di dalam tanda kutip).
Output: <Primary Type>\t1\t<arrest 0/1>

Kompatibel Python 2.7 (yang tersedia di image apache/hadoop) dan Python 3.
"""
from __future__ import print_function

import csv
import sys

IDX_PRIMARY_TYPE = 5
IDX_ARREST = 8
JUMLAH_KOLOM = 22


def baca_stdin():
    if sys.version_info[0] >= 3:
        import io
        return io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8", errors="replace")
    return sys.stdin


def counter(nama):
    # Counter Hadoop Streaming; muncul di ringkasan job.
    sys.stderr.write("reporter:counter:UAS,{0},1\n".format(nama))


for baris in csv.reader(baca_stdin()):
    if not baris or baris[0] == "ID":  # header (muncul di split pertama)
        continue
    if len(baris) != JUMLAH_KOLOM:
        counter("baris_rusak")
        continue
    jenis = baris[IDX_PRIMARY_TYPE].strip().upper()
    if not jenis:
        counter("jenis_kosong")
        continue
    ditangkap = 1 if baris[IDX_ARREST].strip().lower() == "true" else 0
    print("{0}\t1\t{1}".format(jenis, ditangkap))

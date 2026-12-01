#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Reducer Hadoop Streaming: agregasi per Primary Type.

Input : <Primary Type>\t<jumlah>\t<ditangkap>  (terurut berdasarkan kunci oleh Hadoop)
Output: <Primary Type>\t<total>\t<ditangkap>\t<persen_ditangkap>

Kompatibel Python 2.7 dan Python 3.
"""
from __future__ import print_function

import sys


def keluarkan(jenis, total, ditangkap):
    persen = 100.0 * ditangkap / total if total else 0.0
    print("{0}\t{1}\t{2}\t{3:.2f}".format(jenis, total, ditangkap, persen))


jenis_kini, total, ditangkap = None, 0, 0
for baris in sys.stdin:
    bagian = baris.rstrip("\n").split("\t")
    if len(bagian) != 3:
        continue
    jenis, n, a = bagian[0], int(bagian[1]), int(bagian[2])
    if jenis != jenis_kini:
        if jenis_kini is not None:
            keluarkan(jenis_kini, total, ditangkap)
        jenis_kini, total, ditangkap = jenis, 0, 0
    total += n
    ditangkap += a

if jenis_kini is not None:
    keluarkan(jenis_kini, total, ditangkap)

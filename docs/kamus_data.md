# Kamus Data — Chicago Crimes (2001 s.d. sekarang)

## 1. Metadata dataset

| Atribut | Nilai |
|---|---|
| Nama dataset | *Crimes - 2001 to Present* |
| Penerbit | City of Chicago — Chicago Police Department (CLEAR system) |
| Sumber | Chicago Data Portal — https://data.cityofchicago.org/Public-Safety/Crimes-2001-to-Present/ijzp-q8t2 |
| Lisensi | *Terms of Use* City of Chicago Data Portal (https://www.chicago.gov/city/en/narr/foia/data_disclaimer.html) — **cek ulang sebelum dicantumkan di laporan** |
| Tanggal unduh | 1 Desember 2026 |
| Nama file asli | `Crimes_-_2001_to_Present_20261201.csv` |
| Nama file di proyek | `data/chicago_crimes.csv` → HDFS `/user/hadoop/raw/chicago_crimes.csv` |
| Format | CSV, header di baris pertama, nilai dalam tanda kutip ganda |
| Ukuran | 2.415.648.579 byte (2,42 GB / 2,25 GiB) |
| Jumlah baris | 8.689.700 (tidak termasuk header) |
| Jumlah kolom | 22 |
| Rentang waktu (`Date`) | 1 Jan 2001 00:00 s.d. 22 Nov 2026 00:00 |
| Duplikat | 0 duplikat `ID`, 0 duplikat baris penuh |

**Privasi.** Dataset tidak memuat nama korban/pelaku. Alamat hanya sampai tingkat blok (`047XX N RAVENSWOOD AVE`) dan koordinat sudah digeser oleh penerbit ke titik di blok yang sama, sehingga tidak perlu anonimisasi tambahan.

**Kesesuaian dengan ketentuan UAS.** ≥1.000.000 baris ✅ · ≥500 MB ✅ · ≥5 kolom ✅ · ada kolom waktu (`Date`, `Year`) dan kategori (`Primary Type`, `District`, dst.) ✅ · ≤~5 GB ✅ · data asli dari sumber (bukan digandakan) ✅.

## 2. Kamus kolom

Kolom "Kosong" = null atau string kosong pada data mentah. "~Unik" = perkiraan jumlah nilai unik (`approx_count_distinct`). Tipe = tipe yang direncanakan setelah pembersihan (di data mentah semua dibaca sebagai string).

| # | Kolom | Tipe | Deskripsi | Contoh | Kosong | ~Unik |
|---|---|---|---|---|---|---|
| 1 | `ID` | long | ID unik catatan kejadian | 14397848 | 0 (0,00%) | 8,39 jt |
| 2 | `Case Number` | string | Nomor perkara Records Division CPD; satu perkara dapat memuat lebih dari satu catatan | JK498786 | 0 (0,00%) | 8,52 jt |
| 3 | `Date` | timestamp | Tanggal dan jam kejadian (kadang perkiraan), format `MM/dd/yyyy hh:mm:ss a` | 11/22/2026 12:00:00 AM | 0 (0,00%) | 3,72 jt |
| 4 | `Block` | string | Alamat yang disamarkan ke tingkat blok | 047XX N RAVENSWOOD AVE | 0 (0,00%) | 61.765 |
| 5 | `IUCR` | string | Kode Illinois Uniform Crime Reporting; terkait langsung dengan `Primary Type` + `Description` | 1320 | 0 (0,00%) | 412 |
| 6 | `Primary Type` | string | Kategori utama kode IUCR (jenis kejahatan) | CRIMINAL DAMAGE | 0 (0,00%) | 34 (pasti) |
| 7 | `Description` | string | Subkategori kode IUCR | TO VEHICLE | 0 (0,00%) | 547 |
| 8 | `Location Description` | string | Jenis tempat kejadian | STREET | 17.009 (0,20%) | 231 |
| 9 | `Arrest` | boolean | Apakah terjadi penangkapan | false | 0 (0,00%) | 2 |
| 10 | `Domestic` | boolean | Apakah kejadian terkait kekerasan dalam rumah tangga (Illinois Domestic Violence Act) | false | 0 (0,00%) | 2 |
| 11 | `Beat` | string | Beat polisi (wilayah patroli terkecil) tempat kejadian | 1912 | 0 (0,00%) | 316 |
| 12 | `District` | string | Distrik polisi tempat kejadian | 019 | 47 (0,00%) | 26 |
| 13 | `Ward` | int | Ward (distrik dewan kota) tempat kejadian | 47 | 614.804 (7,08%) | 50 |
| 14 | `Community Area` | int | Community area (77 wilayah komunitas Chicago) | 4 | 613.715 (7,06%) | 80 |
| 15 | `FBI Code` | string | Klasifikasi kejahatan menurut FBI NIBRS | 14 | 0 (0,00%) | 27 |
| 16 | `X Coordinate` | double | Koordinat X (State Plane Illinois East, NAD 1983), sudah digeser | 1163373 | 101.274 (1,17%) | 74.586 |
| 17 | `Y Coordinate` | double | Koordinat Y (State Plane Illinois East, NAD 1983), sudah digeser | 1931442 | 101.274 (1,17%) | 120.558 |
| 18 | `Year` | int | Tahun kejadian | 2026 | 0 (0,00%) | 27 |
| 19 | `Updated On` | timestamp | Waktu terakhir catatan diperbarui | 11/29/2026 03:43:30 PM | 0 (0,00%) | 8.388 |
| 20 | `Latitude` | double | Lintang lokasi (sudah digeser) | 41.96751814 | 101.274 (1,17%) | 906.948 |
| 21 | `Longitude` | double | Bujur lokasi (sudah digeser) | -87.674675639 | 101.274 (1,17%) | 900.738 |
| 22 | `Location` | string | Gabungan `(Latitude, Longitude)`; redundan | (41.96751814, -87.674675639) | 101.274 (1,17%) | 939.444 |

## 3. Temuan kualitas data (bahan Tahap 4 — pembersihan)

| Temuan | Jumlah | Rencana penanganan (usulan) |
|---|---|---|
| `Ward` / `Community Area` kosong | ±614 rb (±7%) | Tidak dibuang secara global; dikecualikan hanya pada analisis per wilayah |
| Koordinat kosong | 101.274 (1,17%) | Dikecualikan hanya pada analisis spasial |
| Koordinat di luar kotak kota Chicago (lat 41,6–42,1; lon −87,95 s.d. −87,5) | 149 | Dianggap tidak wajar; koordinat dijadikan null |
| `Location Description` kosong | 17.009 (0,20%) | Diisi `UNKNOWN` |
| `District` kosong | 47 | Diisi `UNKNOWN` atau dibuang |
| `Primary Type` 34 nilai unik (hitungan pasti dari job MapReduce); ada nama ganda `CRIM SEXUAL ASSAULT` (27.223) dan `CRIMINAL SEXUAL ASSAULT` (14.586) | 27.223 | Gabungkan `CRIM SEXUAL ASSAULT` → `CRIMINAL SEXUAL ASSAULT` |
| `Year` 27 nilai (2001–2026), 2026 belum setahun penuh | — | Perhatikan saat membandingkan tren tahunan |
| `Location` redundan dengan `Latitude`/`Longitude` | — | Kolom dibuang |
| Duplikat `ID` / baris | 0 | Tetap jalankan `dropDuplicates(["ID"])` sebagai pengaman |

## 4. Distribusi ringkas

**Arrest:** false 6.522.613 (75,1%) · true 2.167.087 (24,9%)
**Domestic:** false 7.184.492 (82,7%) · true 1.505.208 (17,3%)

**10 `Primary Type` terbanyak:**

| Primary Type | Jumlah |
|---|---|
| THEFT | 1.845.565 |
| BATTERY | 1.582.801 |
| CRIMINAL DAMAGE | 986.601 |
| NARCOTICS | 771.030 |
| ASSAULT | 587.801 |
| OTHER OFFENSE | 543.186 |
| BURGLARY | 460.558 |
| MOTOR VEHICLE THEFT | 451.003 |
| DECEPTIVE PRACTICE | 405.609 |
| ROBBERY | 319.931 |

*Sumber angka: `jobs/profil_data.py` dijalankan pada klaster proyek, 1 Desember 2026 (durasi ±4 menit).*

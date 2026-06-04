# Setup — Spark + Delta Lake (CryptoWatch Lakehouse)

Panduan ini menjelaskan cara menjalankan pipeline Bronze → Silver → Gold
di lingkungan lokal maupun di dalam container Docker.

---

## Prasyarat

### Python packages

```bash
# Dari root repo ETS:
pip install -r requirements.txt
```

Pastikan `requirements.txt` mengandung:
```
pyspark>=3.5.0
delta-spark>=3.1.0
```

### Java

PySpark 3.5 membutuhkan Java 8/11/17. Proyek ini memakai **Java 17** (Temurin)
agar konsisten dengan pipeline ETS (lihat README utama). Cek dengan:
```bash
java -version   # harus 17.x
```

Jika belum ada, install OpenJDK 17:
```bash
# Ubuntu/Debian
sudo apt-get install openjdk-17-jdk

# macOS
brew install openjdk@17

# Windows: Eclipse Adoptium/Temurin 17, lalu set JAVA_HOME (lihat README utama)
```

---

## Cara Menjalankan (Urutan Wajib)

### Step 1 — Bronze (ingest dari HDFS atau lokal)

```bash
# Jika Hadoop aktif dan HDFS berisi data dari consumer ETS:
python lakehouse/01_bronze.py

# Jika HDFS tidak aktif (otomatis pakai live copy atau dummy data):
python lakehouse/01_bronze.py --use-local

# Dengan path JSON lokal eksplisit:
python lakehouse/01_bronze.py --use-local \
    --api-path ./sample_data/api \
    --rss-path ./sample_data/rss
```

Output:
- `./lakehouse_data/bronze/crypto_api/`  (Delta table)
- `./lakehouse_data/bronze/crypto_rss/`  (Delta table)

---

### Step 2 — Silver (cleaning + Time Travel demo)

```bash
python lakehouse/02_silver.py
```

Output:
- `./lakehouse_data/silver/crypto_api/`  (Delta table, cleaned)
- `./lakehouse_data/silver/crypto_rss/`  (Delta table, cleaned)
- Time Travel demo langsung tampil di terminal
- Schema Evolution demo (+2 bonus) tampil di terminal

---

### Step 3 — Gold (aggregasi + enhanced analysis)

```bash
python lakehouse/03_gold.py
```

Output (semua Delta tables di `./lakehouse_data/gold/`):
- `crypto_stats`             — REPRO: statistik per simbol
- `crypto_hourly_volatility` — REPRO: volatilitas per jam
- `crypto_spike_alerts`      — ENHANCED: anomali z-score
- `crypto_news_price_join`   — ENHANCED: cross-source join
- `crypto_price_trend`       — ENHANCED: tren NAIK/TURUN/STABIL

---

### Bonus: Dashboard dari Gold (+5) — pilih salah satu opsi

**OPSI A (utama)** — Flask membaca Gold Delta secara langsung (port 5001):
```bash
python dashboard/app_lakehouse.py
```
Buka `http://localhost:5001`.

**OPSI B (alternatif)** — ekspor Gold ke `spark_results.json` lalu pakai `app.py` lama:
```bash
python lakehouse/04_update_dashboard.py
python dashboard/app.py
```
Buka `http://localhost:5000` — dashboard `app.py` kini membaca data yang berasal dari Gold Delta.

---

## Catatan: Spark dijalankan di Host (bukan di Container)

Pada setup kami, ketiga script lakehouse dijalankan langsung dari **host**
(venv Python + PySpark), **bukan** dari dalam container. `docker-compose-hadoop.yml`
**tidak menyediakan container Spark** (`spark-master`), hanya namenode/datanode/YARN.

Konsekuensinya, hostname internal `namenode` tidak bisa di-resolve dari host,
sehingga `01_bronze.py` otomatis fallback ke live copy consumer
(`dashboard/data/live_*.json`). Ini sudah didokumentasikan di `README_lakehouse.md`
(Catatan kejujuran sumber data Bronze) dan diperbolehkan oleh FAQ tugas.

Output Delta `./lakehouse_data/` akan berada di folder repo pada host.
Jika ingin benar-benar membaca HDFS langsung dari Spark, jalankan Spark di dalam
container yang satu Docker network dengan namenode, atau pakai WebHDFS (port 9870)
seperti pada `spark/analysis.py`.

---

## Struktur Output

```
lakehouse_data/
├── bronze/
│   ├── crypto_api/      ← Delta table (raw API + metadata)
│   └── crypto_rss/      ← Delta table (raw RSS + metadata)
├── silver/
│   ├── crypto_api/      ← Delta table (cleaned, casted, no-dup)
│   └── crypto_rss/      ← Delta table (cleaned, casted, no-dup)
└── gold/
    ├── crypto_stats/              ← REPRO
    ├── crypto_hourly_volatility/  ← REPRO
    ├── crypto_spike_alerts/       ← ENHANCED
    ├── crypto_news_price_join/    ← ENHANCED + bonus cross-source
    └── crypto_price_trend/        ← ENHANCED
```

---

## Troubleshooting

| Error | Solusi |
|-------|--------|
| `delta-spark not found` | `pip install delta-spark==3.1.0` |
| `Java not found` | Install OpenJDK 17, set `JAVA_HOME` |
| `No module named 'distutils'` (Python 3.12) | `pip install setuptools` |
| `No module named 'kafka.vendor.six.moves'` | Ganti ke fork: `pip uninstall kafka-python -y && pip install kafka-python-ng` |
| `HDFS connection refused` | Gunakan `--use-local` flag |
| `Bronze not found` | Jalankan `01_bronze.py` dulu |
| `Silver not found` | Jalankan `02_silver.py` dulu |
| `py4j.protocol.Py4JError` | Pastikan versi PySpark dan delta-spark kompatibel |
| `AnalysisException: schema mismatch` | Tambahkan `.option("mergeSchema", "true")` saat write |

---

## Kompatibilitas Versi

| Library | Versi |
|---------|-------|
| PySpark | 3.5.x |
| delta-spark | 3.1.0 |
| delta-spark package | `io.delta:delta-spark_2.12:3.1.0` |
| Python | 3.11 / 3.12 (hindari 3.14) |
| Java | 17 (Temurin) |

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

PySpark membutuhkan Java 8 atau 11. Cek dengan:
```bash
java -version
```

Jika belum ada, install OpenJDK:
```bash
# Ubuntu/Debian
sudo apt-get install openjdk-11-jdk

# macOS
brew install openjdk@11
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

### Bonus: Dashboard dari Gold (+5)

```bash
python lakehouse/04_update_dashboard.py
python dashboard/app.py
```

Buka `http://localhost:5000` — dashboard akan membaca dari Gold Delta.

---

## Menjalankan di Dalam Container Docker

Jika Anda menggunakan container Spark dari `docker-compose-hadoop.yml`:

```bash
# Masuk ke container spark
docker exec -it spark-master bash

# Jalankan dari dalam container
cd /workspace
python lakehouse/01_bronze.py
python lakehouse/02_silver.py
python lakehouse/03_gold.py
```

Catatan: path `./lakehouse_data/` akan ada di dalam container.
Mount volume jika ingin data persisten di host:
```yaml
volumes:
  - ./lakehouse_data:/workspace/lakehouse_data
```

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
| `Java not found` | Install OpenJDK 11, set `JAVA_HOME` |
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
| Python | 3.9+ |
| Java | 8 atau 11 |

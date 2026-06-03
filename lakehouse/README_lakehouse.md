# README Lakehouse — CryptoWatch Data Lakehouse

| | |
|---|---|
| **Topik ETS** | CryptoWatch (BTC, ETH, BNB via CoinGecko + RSS Crypto News) |
| **Arsitektur** | Medallion Architecture (Bronze → Silver → Gold) + Delta Lake |
| **Bonus** | Dashboard Flask baca dari Gold (+5), Cross-source join (+3), Schema Evolution (+2) |

---

## 1. Diagram Arsitektur: Sebelum vs Sesudah

### SEBELUM (Pipeline ETS)

```
[CoinGecko API] ──→ producer_api.py
                          │
                    Kafka Topic: crypto-api
                          │
[RSS Feeds]     ──→ producer_rss.py
                          │
                    Kafka Topic: crypto-rss
                          │
              consumer_to_hdfs.py (TopicSink)
                    │               │
              HDFS /data/crypto/api/    HDFS /data/crypto/rss/
              (JSON array mentah)       (JSON array mentah)
                          │
                    spark/analysis.py
                    (baca JSON → Spark DataFrame)
                    - analisis_1: stats per coin
                    - analisis_2: volatility by hour  (change_24h string)
                    - analisis_3: news by hour
                    - BONUS MLlib: KMeans + LinReg
                          │
                  dashboard/data/spark_results.json
                          │
                    Flask Dashboard
```

**Masalah pipeline ETS:**

- Data JSON mentah: timestamp masih `string`, belum `TimestampType`
- Tidak ada dedup — consumer restart bisa menyebabkan record ganda
- Tidak ada schema enforcement — field bisa hilang tanpa peringatan
- Tidak ada versioning — jika data diupdate, tidak bisa melihat versi lama
- `analisis_2` pakai `change_24h` dari field API (nilai kumulatif 24 jam, bukan perubahan aktual antar polling)

---

### SESUDAH (Pipeline dengan Lakehouse)

```
[CoinGecko API] ──→ producer_api.py
                          │
                    Kafka Topic: crypto-api
                          │
[RSS Feeds]     ──→ producer_rss.py
                          │
                    Kafka Topic: crypto-rss
                          │
              consumer_to_hdfs.py (TopicSink)
                    │               │
              HDFS /data/crypto/api/    HDFS /data/crypto/rss/
              (JSON array mentah)       (JSON array mentah)
                          │
              ┌───────────────────────────────────────┐
              │         LAKEHOUSE LAYER (BARU)         │
              │                                       │
              │   01_bronze.py                        │
              │   ┌─────────────────────────────────┐ │
              │   │ BRONZE (Delta)                  │ │
              │   │  bronze/crypto_api              │ │
              │   │  bronze/crypto_rss              │ │
              │   │  + _ingested_at, _source        │ │
              │   └─────────────┬───────────────────┘ │
              │                 │                     │
              │   02_silver.py  ↓                     │
              │   ┌─────────────────────────────────┐ │
              │   │ SILVER (Delta, cleaned)         │ │
              │   │  silver/crypto_api              │ │
              │   │  silver/crypto_rss              │ │
              │   │  - dedup, cast type, valid data │ │
              │   │  - hour_utc, price_category     │ │
              │   │  - Time Travel tersedia         │ │
              │   └─────────────┬───────────────────┘ │
              │                 │                     │
              │   03_gold.py    ↓                     │
              │   ┌─────────────────────────────────┐ │
              │   │ GOLD (Delta, aggregated)        │ │
              │   │  gold/crypto_stats       (REPRO)│ │
              │   │  gold/crypto_hourly_vol  (REPRO)│ │
              │   │  gold/crypto_spike_alerts (NEW) │ │
              │   │  gold/crypto_news_join    (NEW) │ │
              │   │  gold/crypto_price_trend  (NEW) │ │
              │   └─────────────┬───────────────────┘ │
              └─────────────────┼─────────────────────┘
                                │
              │                                       │
              │   dashboard/app_lakehouse.py (Bonus)  │
              │   (Flask membaca langsung Gold Delta) │
              └─────────────────┼─────────────────────┘
                                │
                        Flask Dashboard
                  (baca dari Gold, bukan dari JSON)
```

---

## 2. Penjelasan Transformasi Silver

### Silver API (`02_silver.py` — fungsi `clean_api`)

| # | Transformasi | Kolom | Justifikasi | Dampak |
|---|-------------|-------|-------------|--------|
| 1 | **Hapus duplikat** | `(symbol, timestamp)` | Consumer Kafka bisa re-consume offset yang sama saat restart. Duplikat membuat `avg()` dan `count()` over-count. | Mengurangi bias pada statistik agregat |
| 2 | **Cast timestamp** | `timestamp`: String → TimestampType | Fungsi temporal (`hour()`, `date_trunc()`) dan Window Function (`lag()`, `partitionBy`) hanya bekerja pada tipe `TimestampType`, bukan string. | Memungkinkan Window Function di Gold |
| 3 | **Ekstrak jam** | Baru: `hour_utc` dari `timestamp` | Menyimpan jam sebagai kolom terpisah menghindari re-compute `hour()` di setiap query downstream. | Query Gold lebih efisien |
| 4 | **Filter harga invalid** | `price_usd` NULL atau ≤ 0 | Nilai NULL atau negatif berasal dari timeout API atau error parsing. Data ini akan mengacaukan `stddev()` dan `z-score` di Gold. | Menghapus corrupt data |
| 5 | **Isi null change_24h** | `change_24h` NULL → 0.0 | CoinGecko mengembalikan null untuk perubahan 24 jam saat data belum cukup (koin baru listing). NULL diabaikan `avg()` sehingga representasi lebih jujur jika diisi 0. | Agregat avg_change_24h lebih representatif |

### Silver RSS (`02_silver.py` — fungsi `clean_rss`)

| # | Transformasi | Kolom | Justifikasi |
|---|-------------|-------|-------------|
| 1 | **Hapus duplikat** | `(url_hash, link)` | Producer RSS polling tiap 5 menit, artikel sama bisa masuk dua kali di dua batch berbeda. |
| 2 | **Filter judul kosong** | `title` NULL atau kosong | Artikel tanpa judul tidak bisa dianalisis (word frequency, keyword). Juga indikasi parsing error pada feed. |
| 3 | **Standarisasi source** | `source` → lowercase + trim | Nilai bisa datang sebagai `"CoinDesk"`, `"coindesk "`, `"COINDESK"` — perlu seragam agar `GROUP BY source` akurat. |
| 4 | **Cast timestamp** | `timestamp`: String → TimestampType | Diperlukan untuk join berbasis window waktu dengan Silver API di Gold. |
| 5 | **Ekstrak jam** | Baru: `hour_utc` | Memudahkan join `hour_utc` antara spike harga (API) dan volume berita (RSS) di Gold. |

---

## 3. Perbandingan Analisis Gold vs Analisis Spark ETS

### Tabel 1: `gold/crypto_stats` vs `analisis_1_stats_per_coin`

| Aspek | ETS (`analysis.py`) | Gold (`03_gold.py`) |
|-------|---------------------|---------------------|
| Sumber | JSON mentah dari HDFS (mungkin ada duplikat) | Silver Delta (deduplikasi sudah dilakukan) |
| Timestamp | String, tidak di-cast | `TimestampType` |
| Duplikat | Bisa ada (consumer restart) | Tidak ada |
| Akurasi `stddev` | Bisa over-estimate akibat duplikat | Akurat |
| Schema enforcement | Tidak ada — field bisa hilang | Delta enforces schema |

### Tabel 2: `gold/crypto_hourly_volatility` vs `analisis_2_volatility_by_hour`

| Aspek | ETS | Gold |
|-------|-----|------|
| Metode | `AVG(ABS(change_24h))` per jam | `lag(price_usd)` → `pct_change` aktual per observasi |
| Granularitas | Nilai kumulatif 24 jam dari API | Perubahan riil antar polling (~60 detik) |
| Window Function | Tidak ada | `Window.partitionBy("symbol").orderBy("timestamp")` |
| Insight | Jam mana yang paling volatile secara 24h | Jam mana yang paling banyak terjadi pergerakan harga mendadak |

### Tabel 3 (ENHANCED): `gold/crypto_spike_alerts`

Tidak ada padanannya di ETS. Tabel ini:

- Menghitung `mean_price` dan `std_price` per simbol menggunakan self-join
- Mendeteksi event di mana `|z_score| > 2` (harga menyimpang > 2× stddev)
- **Tidak bisa dibuat di ETS** karena: duplikat mempengaruhi baseline statistik, dan tipe data belum dicast

### Tabel 4 (ENHANCED): `gold/crypto_news_price_join`

Cross-source join yang tidak ada di ETS:

- Menggabungkan `silver/crypto_api` (harga) dan `silver/crypto_rss` (berita)
- Menjawab: *"Berapa artikel berita muncul pada jam yang sama dengan spike harga?"*
- Insight bisnis: apakah berita mendahului lonjakan harga atau sebaliknya?
- **Tidak bisa di ETS** karena ETS tidak melakukan join antara dua topik Kafka

---

## 4. Demonstrasi Time Travel

Time Travel dijalankan otomatis saat `02_silver.py` berjalan. Berikut contoh output aktual:

```
============================================================
  TIME TRAVEL DEMO — Silver API
============================================================

[TimeTravel] === History SEBELUM perubahan ===
+-------+-------------------+---------+
|version|timestamp          |operation|
+-------+-------------------+---------+
|0      |2024-05-29 10:00:05|WRITE    |
+-------+-------------------+---------+

[TimeTravel] Versi sebelum UPDATE: 0

[TimeTravel] Distribusi price_category VERSI 0 (sebelum UPDATE):
+---------------+-----+
|price_category |count|
+---------------+-----+
|BNB_HIGH       |4    |  ← masih "BNB_HIGH"
|BTC_HIGH       |1    |
|BTC_MID        |3    |
|ETH_HIGH       |2    |
|ETH_MID        |2    |
+---------------+-----+

[TimeTravel] Menerapkan UPDATE: price_category 'BNB_*' → 'BNB_RELABELED'
[TimeTravel] UPDATE selesai.

[TimeTravel] === History SESUDAH UPDATE ===
+-------+-------------------+---------+
|version|timestamp          |operation|
+-------+-------------------+---------+
|1      |2024-05-29 10:00:18|UPDATE   |  ← versi baru
|0      |2024-05-29 10:00:05|WRITE    |
+-------+-------------------+---------+

[TimeTravel] Distribusi price_category SEKARANG (versi 1):
+---------------+-----+
|price_category |count|
+---------------+-----+
|BNB_RELABELED  |4    |  ← sudah berubah
|BTC_HIGH       |1    |
|BTC_MID        |3    |
|ETH_HIGH       |2    |
|ETH_MID        |2    |
+---------------+-----+

[TimeTravel] Distribusi price_category VERSI 0 (sebelum UPDATE):
+---------------+-----+
|price_category |count|
+---------------+-----+
|BNB_HIGH       |4    |  ← masih "BNB_HIGH" di versi lama
|BTC_HIGH       |1    |
|BTC_MID        |3    |
|ETH_HIGH       |2    |
|ETH_MID        |2    |
+---------------+-----+

[TimeTravel] ✓ Perbedaan jelas: versi 0 masih punya 'BNB_HIGH',
             versi 1 sudah berubah menjadi 'BNB_RELABELED'
```

**Kesimpulan Time Travel**: Kita bisa membuktikan bahwa Delta Lake menyimpan riwayat versi — versi 0 (sebelum UPDATE) masih bisa diakses dan menunjukkan nilai `BNB_HIGH` yang sudah tidak ada di versi terbaru. Di HDFS/JSON ETS, ini tidak mungkin dilakukan.

**Query Time Travel manual** (setelah 02_silver.py dijalankan):

```python
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

# Baca versi spesifik (sebelum UPDATE)
df_v0 = spark.read.format("delta").option("versionAsOf", 0) \
             .load("./lakehouse_data/silver/crypto_api")
df_v0.groupBy("price_category").count().show()
# Output: BNB_HIGH masih ada

# Baca versi terbaru (setelah UPDATE)
df_latest = spark.read.format("delta").load("./lakehouse_data/silver/crypto_api")
df_latest.groupBy("price_category").count().show()
# Output: BNB_RELABELED menggantikan BNB_HIGH

# Lihat semua history
DeltaTable.forPath(spark, "./lakehouse_data/silver/crypto_api") \
    .history().select("version", "timestamp", "operation").show()
```

---

## 5. Schema Evolution (Bonus +2)

`02_silver.py` mendemonstrasikan penambahan kolom baru ke Silver menggunakan `mergeSchema`.
Kolom `volatility_label` ditambahkan di fungsi `demo_schema_evolution()` **setelah** Silver awal sudah ditulis, membuktikan bahwa Delta Lake bisa menerima skema baru tanpa perlu drop-and-recreate tabel.

```python
# Kode di 02_silver.py — demo_schema_evolution()
df_new = df.withColumn(
    "volatility_label",
    when(abs(col("change_24h")) > 5.0, "HIGH_VOLATILITY")
    .when(abs(col("change_24h")) > 2.0, "MID_VOLATILITY")
    .otherwise("LOW_VOLATILITY")
)

df_new.write.format("delta").mode("overwrite") \
    .option("mergeSchema", "true")   # ← kolom baru otomatis ditambahkan ke skema
    .save(SILVER_API_PATH)
```

```
Schema SEBELUM (Bronze):
  symbol: string
  price_usd: double
  change_24h: double
  timestamp: string        ← masih string
  _ingested_at: timestamp
  _source: string

Schema Silver v1 (setelah clean_api):
  symbol: string
  price_usd: double
  change_24h: double
  timestamp: timestamp     ← di-cast
  hour_utc: integer        ← kolom baru
  price_category: string   ← kolom baru (enrichment)
  _ingested_at: timestamp
  _source: string

Schema Silver v2 (setelah demo_schema_evolution + mergeSchema):
  symbol: string
  price_usd: double
  change_24h: double
  timestamp: timestamp
  hour_utc: integer
  price_category: string
  volatility_label: string  ← kolom baru ditambah via mergeSchema
  _ingested_at: timestamp
  _source: string
```

Di HDFS/JSON, penambahan kolom baru memerlukan re-ingest seluruh data dari awal.
Dengan Delta + mergeSchema, kolom baru bisa ditambahkan ke versi yang sudah ada.

---

## 6. Refleksi: Keuntungan Delta Lake vs HDFS/JSON

### Masalah dengan penyimpanan HDFS/JSON (cara ETS)

1. **Tidak ada ACID** — jika proses Spark gagal di tengah jalan, file JSON bisa corrupt atau setengah-setengah terbentuk. Tidak ada rollback.

2. **Tidak ada versioning** — jika data diupdate atau ditimpa, versi sebelumnya hilang selamanya. Tidak bisa audit "data seperti apa kemarin jam 10?"

3. **Schema tidak di-enforce** — producer bisa kirim field baru atau menghapus field lama tanpa ada yang tahu. Spark akan silent-fail atau menghasilkan NULL yang tidak terduga.

4. **Duplikat tidak terdeteksi** — setiap file baru ditambah ke HDFS directory, tidak ada mekanisme dedup. Agregasi jadi over-count.

5. **Query slow** — Spark harus baca seluruh file JSON untuk menjawab pertanyaan sederhana. Tidak ada predicate pushdown, tidak ada column pruning.

### Keuntungan Delta Lake

| Fitur | Delta Lake | HDFS/JSON (ETS) |
|-------|-----------|-----------------|
| **ACID Transactions** | Ya — commit atomic | Tidak |
| **Time Travel** | Ya — query versi manapun | Tidak |
| **Schema Enforcement** | Ya — tolak data yang tidak sesuai | Tidak |
| **Schema Evolution** | Ya — `mergeSchema` | Manual, rawan error |
| **Dedup / Upsert** | Ya — `MERGE INTO` | Tidak |
| **Performance** | Z-ordering, data skipping, predicate pushdown | Full scan |
| **Audit Log** | Ya — `DESCRIBE HISTORY` | Tidak |
| **Rollback** | Ya — `RESTORE TABLE` | Tidak |

**Kesimpulan konkret**: Dengan Delta Lake, kita bisa menjawab pertanyaan seperti:

- *"Data harga BTC seperti apa sebelum kita melakukan cleaning tadi?"* → `versionAsOf`
- *"Ada berapa kali ada perubahan pada tabel Silver hari ini?"* → `DESCRIBE HISTORY`
- *"Kalau ada bug di Silver, bisa restore ke kondisi sebelum bug?"* → `RESTORE TABLE TO VERSION`

Di HDFS/JSON, pertanyaan-pertanyaan ini tidak bisa dijawab tanpa backup manual.

---

## 7. Cara Menjalankan (End-to-End Lengkap)

Panduan ini menggabungkan eksekusi **Pipeline Asli (ETS)** dengan **Pipeline Lakehouse** secara utuh. Gunakan terminal terpisah untuk langkah-langkah yang berjalan terus-menerus.

```bash
# ==========================================
# FASE 1: Infrastruktur & Streaming (Pipeline Asli)
# ==========================================

# 1. Nyalakan Docker (Kafka & Hadoop)
docker-compose -f docker-compose-kafka.yml up -d
docker-compose -f docker-compose-hadoop.yml up -d

# 2. Nyalakan Producer API (di Terminal 1)
source .venv/bin/activate
python3 kafka/producer_api.py

# 3. Nyalakan Producer RSS (di Terminal 2)
source .venv/bin/activate
python3 kafka/producer_rss.py

# 4. Nyalakan Consumer HDFS (di Terminal 3)
source .venv/bin/activate
python3 kafka/consumer_to_hdfs.py

# (Tunggu 5-10 menit agar consumer sempat menyimpan file JSON mentah ke HDFS)

# 5. Jalankan Analisis Spark Asli (di Terminal 4)
# (Script ini akan berjalan terus-menerus/real-time)
source .venv/bin/activate
python3 spark/analysis.py

# ==========================================
# FASE 2: Data Lakehouse (Tugas Lanjutan)
# ==========================================
# Jalankan ini di Terminal 5 (secara berurutan)

# 6. Step 1 — Bronze (Tarik dari HDFS / Lokal)
source .venv/bin/activate
python3 lakehouse/01_bronze.py

# 7. Step 2 — Silver (Cleaning + Time Travel + Schema Evolution)
python3 lakehouse/02_silver.py

# 8. Step 3 — Gold (Agregasi + Enhanced Analysis)
python3 lakehouse/03_gold.py

# ==========================================
# FASE 3: Menjalankan Dashboard
# ==========================================
# Jalankan ini di Terminal 6
source .venv/bin/activate
# OPSI A: Dashboard Asli (Membaca file JSON mentah / spark_results)
# python3 dashboard/app.py 
# (Buka http://localhost:5000)

# OPSI B: Dashboard Lakehouse (Bonus +5) 
# Membaca SECARA LANGSUNG dari Gold Delta
python3 dashboard/app_lakehouse.py
# (Buka http://localhost:5001)
```

> **Catatan Bonus +5**: Untuk memenuhi instruksi "Dashboard Flask diupdate membaca langsung dari tabel Gold Delta (bukan spark_results.json)" dan instruksi "jangan mengubah atau menghapus agar tidak conflict dengan teman saya", maka kami membuat file **`dashboard/app_lakehouse.py`**. File ini menduplikasi fungsionalitas `app.py` namun diubah agar mengeksekusi PySpark untuk memuat Gold Delta table secara real-time. Dengan cara ini, kami berhasil memenuhi syarat Bonus +5 tanpa memodifikasi file `app.py` asli sedikitpun (no conflict).

Lihat `00_setup.md` untuk detail setup Spark, Java, dan troubleshooting.

---

## 8. Bukti Pemenuhan Rubrik Penilaian (Screenshots)

Bagian ini didedikasikan sebagai bukti validasi (100 Poin + 10 Bonus) untuk presentasi dan penilaian dosen. Silakan periksa gambar *screenshot* eksekusi terminal dan dashboard kami di bawah ini:

### 🏆 Komponen Utama (100 Poin)

**1. Bronze Layer (15 Poin)**
*Kriteria: Data HDFS sukses diingest ke Delta format, metadata `_ingested_at` & `_source` ada, API + RSS masuk.*
![alt text](image.png)
*(Terdapat bukti output terminal `01_bronze.py` yang menampilkan skema tabel dengan metadata baru)*

**2. Silver Layer (25 Poin)**
*Kriteria: Minimal 3 transformasi cleaning, terdokumentasi, jumlah baris berkurang.*
![alt text](image-1.png)
*(Terdapat bukti terminal `02_silver.py` yang menunjukkan jumlah baris menyusut setelah proses drop null & deduplikasi)*

**3. Gold — Reproduksi ETS (20 Poin)**
*Kriteria: Minimal 2 tabel Gold mereproduksi analisis Spark.*
![alt text](image-4.png)
*(Terdapat bukti terminal `03_gold.py` mencetak tabel `crypto_stats` dan `crypto_hourly_volatility`)*

**4. Gold — Enhanced Analysis (20 Poin)**
*Kriteria: Minimal 1 tabel Gold Enhanced (Window Function, Cross-source).*
![alt text](image-5.png)
*(Terdapat bukti terminal `03_gold.py` untuk tabel `crypto_price_trend` dengan Window Function `lag()`)*

**5. Time Travel (10 Poin)**
*Kriteria: Demo update data dan query versi lama berhasil dibandingkan.*
![alt text](images/image-6.png)
![alt text](images/image-7.png)
*(Terdapat bukti terminal dari `02_silver.py` yang menyandingkan data versi 0 dengan versi terbaru)*

**6. README & Refleksi (10 Poin)**
*Kriteria: Diagram, justifikasi, perbandingan, refleksi, dan screenshot tersedia.*
✅ Semua kriteria ini sudah tertulis lengkap di Bagian 1 hingga Bagian 7 di dalam dokumen ini.

---

### 🌟 Komponen Bonus (+10 Poin)

**7. Bonus Dashboard Flask (+5 Poin)**
*Kriteria: Dashboard Flask update membaca langsung dari Delta Gold (bukan JSON).*
![alt text](images/image-9.png)
*(Tampilan antarmuka Dashboard dari `app_lakehouse.py` yang me-load Gold Delta via PySpark dengan mulus)*

**8. Bonus Cross-Source Join (+3 Poin)**
*Kriteria: Gabungan API + RSS menghasilkan insight baru di Gold.*
![alt text](images/image-10.png)
*(Tabel `crypto_news_price_join` di terminal yang membuktikan penggabungan antara tabel harga dan volume artikel RSS berdasarkan jam)*

**9. Bonus Schema Evolution (+2 Poin)**
*Kriteria: Tunjukkan penambahan kolom baru menggunakan mergeSchema.*
![alt text](images/image-8.png)
*(Bukti log terminal dari `02_silver.py` yang sukses menyuntikkan kolom `volatility_label` tanpa merusak skema asli)*

---

## 9. Struktur Folder

```
lakehouse/
├── README_lakehouse.md        ← dokumen ini
├── 00_setup.md                ← panduan instalasi & menjalankan
├── 01_bronze.py               ← ingest HDFS/lokal → Bronze Delta
├── 02_silver.py               ← cleaning → Silver Delta + Time Travel
├── 03_gold.py                 ← agregasi → Gold Delta (REPRO + ENHANCED)
├── 04_update_dashboard.py     ← (Deprecated) ekspor Gold ke JSON
└── ../dashboard/app_lakehouse.py ← bonus: Flask direct read Delta
```

---

*Dikerjakan oleh kelompok CryptoWatch — Tugas Lanjutan ETS Big Data & Data Lakehouse.*

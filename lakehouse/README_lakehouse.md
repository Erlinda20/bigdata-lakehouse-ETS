# README Lakehouse — CryptoWatch Data Lakehouse

| | |
|---|---|
| **Topik ETS** | CryptoWatch (BTC, ETH, BNB via CoinGecko + RSS Crypto News) |
| **Arsitektur** | Medallion Architecture (Bronze → Silver → Gold) + Delta Lake |
| **Bonus** | Dashboard Flask baca dari Gold (+5), Cross-source join (+3), Schema Evolution (+2) |

---

## 0. Penjelasan Sederhana (Untuk Presentasi)

### 🏗️ Gambaran Besar: Dari ETS ke Lakehouse

Di ETS, kita sudah punya pipeline yang berjalan:
data harga kripto dan berita masuk lewat Kafka, disimpan di HDFS sebagai file JSON,
lalu dianalisis Spark, dan ditampilkan di dashboard.

**Masalahnya:** data di HDFS itu seperti tumpukan kertas — tidak terorganisir,
tidak bisa diedit dengan aman, dan kalau ada yang salah tidak bisa dikembalikan.

Di tugas ini, kita **upgrade** pipeline tersebut dengan menambahkan tiga lapisan
penyimpanan yang lebih rapi menggunakan **Delta Lake**. Konsepnya seperti dapur restoran:

```
Bahan baku masuk  →  Gudang bahan baku  →  Dapur persiapan  →  Piring siap saji
(Data dari Kafka)     (BRONZE)              (SILVER)            (GOLD)
```

---

### 🟫 Bronze Layer — "Gudang Bahan Baku"

**Analogi:** Bayangkan kamu baru belanja bahan makanan dari pasar dan langsung
menaruhnya di gudang. Kamu tidak mengubah apapun — wortel tetap wortel dengan
tanah-tanahnya, tomat tetap tomat. Yang kamu tambahkan hanya **label di rak**:
"masuk jam berapa" dan "datang dari mana".

**Dalam sistem kita:**
- Data harga BTC/ETH/BNB dari CoinGecko **masuk apa adanya** — tidak diubah
- Data berita kripto dari RSS feed **masuk apa adanya** — tidak diubah
- Yang ditambahkan hanya dua kolom:
  - `_ingested_at` → dicatat **jam berapa data masuk** ke sistem
  - `_source` → dicatat **dari mana asalnya** (`"api"` atau `"rss"`)
- Disimpan dalam format **Delta Lake** (bukan file JSON biasa)

**Kenapa penting?**
Kalau nanti ada masalah, kita bisa lihat kapan data masuk dan dari mana.
Ini yang disebut **data lineage** — jejak asal-usul data.

---

### 🥈 Silver Layer — "Dapur Persiapan"

**Analogi:** Sekarang bahan baku dari gudang dibawa ke dapur. Di sini chef mulai
membersihkan: wortel dikupas, tomat yang busuk dibuang, semua dipotong ukuran seragam.
Hasilnya adalah bahan yang **bersih dan siap dimasak** — belum jadi hidangan,
tapi sudah tidak ada yang kotor atau rusak.

**Fungsi Silver:** Membaca data dari Bronze, lalu **membersihkan dan merapikan** agar
data yang masuk ke analisis valid, tidak ganda, dan formatnya benar.

**Perubahan yang terjadi di Silver:**

```
Bronze (kotor/mentah)           Silver (bersih/rapi)
─────────────────────────  →    ──────────────────────────────────────
timestamp: "2024-05-29..."      timestamp: 2024-05-29 10:00:00   ← tipe waktu beneran
price_usd: NULL                 (baris ini DIBUANG)              ← data rusak dibuang
symbol: "BTC"  (muncul 2x)     symbol: "BTC"  (hanya 1)         ← duplikat dibuang
change_24h: NULL                change_24h: 0.0                  ← null diisi 0
(tidak ada kolom jam)           hour_utc: 10                     ← kolom jam ditambah
```

**Dalam sistem kita, ada 5 pembersihan:**

| # | Yang Dibersihkan | Kenapa? |
|---|---|---|
| 1 | **Hapus data duplikat** | Kafka kadang kirim data yang sama dua kali saat sistem restart. Kalau tidak dihapus, rata-rata harga jadi salah karena dihitung dua kali. |
| 2 | **Buang harga yang tidak masuk akal** | Kalau harga BTC tiba-tiba NULL atau 0, itu bukan harga nyata — itu error. Data seperti ini dibuang agar tidak merusak analisis. |
| 3 | **Perbaiki format waktu** | Waktu yang tersimpan awalnya berupa teks biasa seperti `"2024-05-29T10:00:00"`. Diubah ke format waktu yang bisa dihitung, sehingga bisa tanya "berapa harga jam 10 pagi?" |
| 4 | **Tambah kolom jam** | Kolom baru berisi angka jam (0–23) supaya analisis per jam lebih mudah. |
| 5 | **Isi nilai kosong** | Kalau `change_24h` kosong, diisi 0 — karena kosong dan nol berbeda maknanya dalam statistik. |

**Hasilnya:** Data Silver jumlah barisnya lebih sedikit dari Bronze (yang rusak sudah dibuang),
tapi kualitasnya jauh lebih baik dan siap untuk dianalisis.

---

### 🥇 Gold Layer — "Piring Siap Saji"

**Analogi:** Bahan yang sudah bersih dari dapur persiapan sekarang dimasak menjadi hidangan.
Ini yang langsung disajikan ke pelanggan (dosen, dashboard, pengambil keputusan).

**Dalam sistem kita ada 5 "hidangan" (tabel Gold):**

#### Tabel 1 & 2: Reproduksi Analisis ETS (sudah ada, jadi lebih akurat)

| Tabel | Isi | Bedanya dari ETS |
|---|---|---|
| `crypto_stats` | Rata-rata, min, max, standar deviasi harga BTC/ETH/BNB | Di ETS data bisa duplikat → rata-rata bisa meleset. Di sini sudah bersih. |
| `crypto_hourly_volatility` | Seberapa besar perubahan harga tiap jam | Metode sama dengan ETS, tapi input-nya data Silver yang sudah bersih. |

#### Tabel 3, 4, 5: Analisis Baru yang Tidak Bisa Dibuat di ETS

**`crypto_spike_alerts` — Deteksi Lonjakan Harga Tidak Normal**

> Bayangkan harga BTC rata-rata Rp 1 miliar dengan variasi normal ±Rp 50 juta.
> Tiba-tiba harga menyentuh Rp 1,2 miliar — itu sudah di luar batas normal.
> Tabel ini otomatis menandai kejadian seperti itu sebagai **"anomali"**.
> Cara ukurnya disebut z-score: kalau harga menyimpang lebih dari 2× standar deviasi,
> maka itu dianggap spike.

*Kenapa tidak bisa di ETS?* Karena data duplikat membuat standar deviasi palsu,
sehingga batas "normal" pun tidak akurat.

**`crypto_news_price_join` — Berita vs Harga**

> Tabel ini menggabungkan dua sumber data yang sebelumnya terpisah:
> data harga (dari API) dan data berita (dari RSS).
> Pertanyaan yang dijawab: **"Pada jam berapa banyak berita muncul, dan apakah
> saat itu harga sedang naik atau turun?"**

*Kenapa tidak bisa di ETS?* ETS tidak pernah menggabungkan data API dan RSS.
Keduanya dianalisis sendiri-sendiri.

**`crypto_price_trend` — Setiap Momen Harga: Naik, Turun, atau Stabil?**

> Untuk setiap data harga yang masuk, sistem membandingkan dengan harga
> sebelumnya. Kalau naik lebih dari 1% → **NAIK**. Turun lebih dari 1% → **TURUN**.
> Sisanya → **STABIL**. Hasilnya adalah rekaman tren harga momen per momen.

*Kenapa tidak bisa di ETS?* Perbandingan dengan data sebelumnya (disebut `lag()`)
membutuhkan waktu yang sudah diformat dengan benar. Di ETS waktu masih berupa teks,
bukan format waktu yang bisa diurutkan.

---

### ⏱️ Time Travel — "Mesin Waktu Data"

**Analogi:** Bayangkan kamu mengedit dokumen Word dan menyimpan — versi lama hilang.
Tapi kalau kamu pakai Google Docs, ada **riwayat perubahan**: kamu bisa klik "lihat
versi 3 hari lalu" dan dokumen kembali ke kondisi itu. Itulah Time Travel di Delta Lake.

**Yang kita demonstrasikan:**

1. Data Silver pertama kali ditulis → ini **Versi 0**
2. Kita ubah semua kategori harga `BNB_HIGH` menjadi `BNB_RELABELED`
   (simulasi koreksi label oleh tim data) → ini **Versi 1**
3. Meski data sudah berubah, **Versi 0 masih bisa dibaca**:

```
Versi 1 (sekarang):   BNB_RELABELED = 17 baris   ← yang terbaru
Versi 0 (sebelumnya): BNB_HIGH      = 17 baris   ← masih bisa diakses!
```

**Kenapa penting untuk bisnis?**
- Kalau ada bug di pipeline, bisa **rollback** ke data sebelum bug
- Bisa **audit**: "data kita tanggal sekian jam sekian seperti apa?"
- Di HDFS/JSON seperti ETS, begitu file ditimpa → data lama **hilang selamanya**

---

### 💡 Refleksi: Kenapa Lakehouse Lebih Baik dari Sekedar HDFS?

| Kemampuan | HDFS + JSON (ETS) | Delta Lake (Lakehouse) |
|---|---|---|
| Data rusak di tengah proses | File bisa setengah-setengah, tidak ada rollback | Transaksi ACID — berhasil semua atau gagal semua |
| Lihat data versi sebelumnya | ❌ Tidak bisa | ✅ Time Travel (`versionAsOf`) |
| Kolom baru merusak data lama | ❌ Harus ingest ulang semua | ✅ `mergeSchema` — kolom baru ditambah mulus |
| Data duplikat | ❌ Tidak terdeteksi | ✅ `MERGE INTO` untuk upsert |
| Analisis lambat (baca semua file) | ❌ Selalu baca semua | ✅ Hanya baca kolom/baris yang relevan |
| Audit siapa ubah apa kapan | ❌ Tidak ada | ✅ `DESCRIBE HISTORY` |

**Kesimpulan satu kalimat:**
> *Delta Lake mengubah HDFS dari sekedar "tempat simpan file" menjadi
> "database yang bisa di-time-travel, ACID, dan schema-aware" —
> tanpa harus pindah infrastruktur.*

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

> ⚠️ **Catatan kejujuran sumber data Bronze (Windows host).**
> Pada lingkungan kami, Spark dijalankan di **Windows host**, bukan di dalam
> container. Akibatnya hostname internal `namenode` (mis. `hdfs://namenode:8020`)
> **tidak dapat di-resolve** dari host, sehingga `01_bronze.py` otomatis
> *fallback* ke **live copy** hasil consumer ETS:
> `dashboard/data/live_api.json` & `dashboard/data/live_rss.json`
> (file ini berisi salinan event yang sama dengan yang ditulis consumer ke HDFS).
> Jadi data Bronze tetap berasal dari pipeline ETS nyata — hanya jalur bacanya
> via file lokal, bukan `spark.read.json("hdfs://...")` langsung. Sesuai FAQ tugas
> ("Boleh menggunakan file JSON lokal sebagai alternatif jika HDFS sulit diaktifkan,
> catat keterbatasan ini"). Untuk membaca HDFS langsung dari host, gunakan WebHDFS
> (port `9870`) seperti yang sudah dilakukan `spark/analysis.py`, atau jalankan
> Spark di dalam container yang satu network dengan namenode.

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
# FASE 3: Menjalankan Dashboard (pilih SALAH SATU opsi bonus +5)
# ==========================================
# Jalankan ini di Terminal 6
source .venv/bin/activate

# OPSI A (UTAMA) — Dashboard Lakehouse: baca LANGSUNG dari Gold Delta via PySpark
python3 dashboard/app_lakehouse.py
# (Buka http://localhost:5001)

# OPSI B (ALTERNATIF) — ekspor Gold ke spark_results.json lalu pakai app.py lama:
# python3 lakehouse/04_update_dashboard.py
# python3 dashboard/app.py
# (Buka http://localhost:5000)
```

> **Catatan Bonus +5**: Instruksi "Dashboard Flask membaca langsung dari tabel Gold Delta
> (bukan `spark_results.json`)" kami penuhi dengan **`dashboard/app_lakehouse.py`** (OPSI A) —
> Flask yang mengeksekusi PySpark untuk memuat Gold Delta secara real-time, berjalan di port
> `5001` sehingga **tidak memodifikasi `app.py` milik anggota lain** (no conflict). Sebagai
> alternatif, **`04_update_dashboard.py`** (OPSI B) mengekspor Gold ke `spark_results.json`
> agar `app.py` lama bisa menampilkannya tanpa diubah. Cukup pilih salah satu untuk demo.
>
> **Catatan integritas**: Panel "MLlib" pada `app_lakehouse.py` kini menghitung **regresi
> linear nyata** (volume berita/jam vs volatilitas/jam) langsung dari tabel Gold — bukan
> angka hardcoded. Bila data per-jam belum cukup (< 2 titik), panel otomatis disembunyikan.

Lihat `00_setup.md` untuk detail setup Spark, Java, dan troubleshooting.

---

## 8. Bukti Pemenuhan Rubrik Penilaian (Screenshots)

Bagian ini didedikasikan sebagai bukti validasi (100 Poin + 10 Bonus) untuk presentasi dan penilaian dosen. Silakan periksa gambar *screenshot* eksekusi terminal dan dashboard kami di bawah ini:

### 🏆 Komponen Utama (100 Poin)

**1. Bronze Layer (15 Poin)**
*Kriteria: Data HDFS sukses diingest ke Delta format, metadata `_ingested_at` & `_source` ada, API + RSS masuk.*
![alt text](images/image.png)
*(Terdapat bukti output terminal `01_bronze.py` yang menampilkan skema tabel dengan metadata baru)*

**2. Silver Layer (25 Poin)**
*Kriteria: Minimal 3 transformasi cleaning, terdokumentasi, jumlah baris berkurang.*
![alt text](images/image-1.png)
*(Terdapat bukti terminal `02_silver.py` yang menunjukkan jumlah baris menyusut setelah proses drop null & deduplikasi)*

**3. Gold — Reproduksi ETS (20 Poin)**
*Kriteria: Minimal 2 tabel Gold mereproduksi analisis Spark.*
![alt text](images/image-4.png)
*(Terdapat bukti terminal `03_gold.py` mencetak tabel `crypto_stats` dan `crypto_hourly_volatility`)*

**4. Gold — Enhanced Analysis (20 Poin)**
*Kriteria: Minimal 1 tabel Gold Enhanced (Window Function, Cross-source).*
![alt text](images/image-5.png)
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
├── 04_update_dashboard.py     ← bonus +5 (OPSI B): ekspor Gold → spark_results.json (dipakai app.py lama)
└── ../dashboard/app_lakehouse.py ← bonus +5 (OPSI A, utama): Flask direct read Delta (port 5001)
```

---

## 10. Panduan Presentasi Week 13 (10 Menit)

> Presentasi dibagi ke **4 orang**, masing-masing membawakan komponen rubrik tertentu.
> Total waktu: **10 menit** — ikuti alokasi di bawah dengan ketat.
> Sebelum presentasi: pastikan pipeline sudah jalan (`01_bronze.py` → `02_silver.py` → `03_gold.py` selesai)
> dan `app_lakehouse.py` sudah aktif di `http://localhost:5001`.

---

### 👤 Orang 1 — M. Faqih Ridho (5027241123)
**Durasi: 2 menit | Komponen: Arsitektur + Bronze Layer (15 poin)**

#### Yang Ditunjukkan:

**1. Diagram Arsitektur (1 menit)**
Tunjukkan diagram di bagian **1. Diagram Arsitektur: Sebelum vs Sesudah** di README ini.
Jelaskan perbedaan intinya:

> *"Di ETS, pipeline berhenti di Spark — data JSON mentah langsung dianalisis tanpa cleaning.
> Sekarang kami tambahkan lapisan Medallion: Bronze (raw), Silver (cleaned), Gold (aggregated).
> Masing-masing disimpan sebagai Delta Lake, bukan JSON biasa."*

Poin yang harus diucapkan:
- ETS: HDFS JSON → Spark → JSON results → Flask (tidak ada ACID, versioning, schema)
- Lakehouse: HDFS JSON → **Bronze Delta** → **Silver Delta** → **Gold Delta** → Flask (baca langsung)

**2. Demo Bronze Layer (1 menit)**
Jalankan di terminal (atau tunjukkan output yang sudah ada):
```powershell
python lakehouse/01_bronze.py --use-local
```

Yang harus ditunjukkan ke dosen:
- Output: `✓ Berhasil tulis 50 baris ke Bronze (api)` dan `50 baris ke Bronze (rss)`
- Schema Bronze di terminal — pastikan kolom `_ingested_at` dan `_source` terlihat
- Ucapkan: *"Bronze tidak mengubah data sama sekali — hanya menambah dua kolom metadata:
  `_ingested_at` (kapan diingest) dan `_source` ('api' atau 'rss').
  Disimpan Delta Lake sehingga sudah punya ACID transaction sejak layer pertama."*

**Kalimat kunci untuk dosen:**
> *"Bronze adalah raw landing zone — data dari pipeline ETS kita masukkan ke Delta Lake
> tanpa diubah, hanya dicap waktu dan sumbernya. Ini yang membedakan Lakehouse dari
> pipeline lama: dari awal data sudah ACID dan bisa di-query ulang kapan saja."*

---

### 👤 Orang 2 —  Ahmad Yazid Arifuddin (5027241040)
**Durasi: 3 menit | Komponen: Silver Layer (25 poin) + Gold Reproduksi ETS (20 poin)**

#### Yang Ditunjukkan:

**1. Demo Silver Layer (2 menit)**
Tunjukkan output `02_silver.py` yang sudah berjalan (atau jalankan ulang):
```powershell
python lakehouse/02_silver.py
```

Tunjukkan dan jelaskan **5 transformasi** satu per satu dari output terminal:

| Output yang muncul | Yang harus diucapkan |
|---|---|
| `Bronze API: 50 baris (sebelum cleaning)` | "Ini jumlah data mentah dari Bronze." |
| `Setelah hapus duplikat: 50 baris (−0 duplikat)` | "Transformasi 1: hapus duplikat berdasarkan (symbol, timestamp) — consumer Kafka bisa re-consume offset yang sama saat restart." |
| `Setelah filter harga valid: 50 baris (−0 baris)` | "Transformasi 2: filter harga NULL atau ≤ 0 — data corrupt dari API timeout. Kalau ada nilainya, stddev dan z-score di Gold akan bias." |
| Kolom `timestamp` berubah jadi `TimestampType` | "Transformasi 3: cast timestamp string → TimestampType. Tanpa ini, Window Function (lag, hour) tidak bisa jalan." |
| Kolom `hour_utc` muncul | "Transformasi 4: ekstrak jam dari timestamp — kolom baru untuk analisis per jam tanpa re-compute tiap query." |
| `fillna change_24h = 0.0` | "Transformasi 5: isi change_24h null dengan 0 — CoinGecko kadang null saat market baru buka." |

**Kalimat kunci untuk dosen:**
> *"Silver adalah data yang sudah layak dianalisis. Baris berkurang karena duplikat dan
> data corrupt dihapus. Skema lebih kuat karena timestamp sudah typed. Ini yang membuat
> agregasi di Gold lebih akurat dibanding ETS yang langsung baca JSON mentah."*

**2. Demo Gold — Reproduksi ETS (1 menit)**
Tunjukkan output `03_gold.py` bagian REPRO (sudah jalan, tinggal highlight):
```powershell
# Tunjukkan tabel ini dari output yang sudah ada:
# [REPRO] crypto_stats          → 3 baris
# [REPRO] crypto_hourly_volatility → 1 baris
```

Untuk `gold/crypto_stats`, bandingkan dengan ETS:
> *"Tabel ini mereproduksi `analisis_1_stats_per_coin` dari ETS. Kolom sama:
> avg/min/max/stddev price_usd. Tapi hasilnya lebih akurat karena input-nya Silver yang
> sudah de-duplikasi — di ETS, duplikat dari consumer restart bisa membuat avg over-count."*

Untuk `gold/crypto_hourly_volatility`:
> *"Tabel ini mereproduksi `analisis_2` — `AVG(ABS(change_24h))` per jam, metode identik
> dengan ETS. Bedanya input sudah bersih dan timestamp sudah typed, sehingga GROUP BY jam
> tidak bisa salah karena data corrupt."*

**Kalimat kunci untuk dosen:**
> *"Dua tabel Gold ini adalah reproduksi langsung analisis ETS — bisa dibandingkan apples-to-apples.
> Kalau ada perbedaan angka, perbedaan itu berasal dari data yang lebih bersih, bukan dari
> perubahan metode."*

---

### 👤 Orang 3 — Ahmad Wildan Fawwaz (5027241001)
**Durasi: 3 menit | Komponen: Gold Enhanced Analysis (20 poin) + Time Travel (10 poin)**

#### Yang Ditunjukkan:

**1. Demo Gold Enhanced Analysis (1.5 menit)**

Tunjukkan 3 tabel Enhanced dari output `03_gold.py`:

**`gold/crypto_spike_alerts` (anomali z-score):**
> *"Tabel ini TIDAK bisa dibuat di ETS. Kami hitung baseline mean dan stddev per koin,
> lalu deteksi event di mana harga menyimpang lebih dari 2× stddev — disebut z-score.
> Di ETS, duplikat membuat baseline bias sehingga z-score tidak valid.
> Di sini, Silver bersih → baseline akurat → deteksi anomali bisa dipercaya."*

**`gold/crypto_news_price_join` (cross-source join):**
> *"Ini tabel lintas sumber — gabungan Silver API (harga) dengan Silver RSS (berita).
> Per jam, kita lihat berapa artikel berita muncul. Ini menjawab pertanyaan bisnis:
> apakah volume berita mendahului lonjakan harga kripto?
> Di ETS tidak ada join antara kedua topik Kafka sama sekali."*

**`gold/crypto_price_trend` (Window Function lag):**
> *"Tabel ini menggunakan `lag()` Window Function — untuk setiap observasi harga,
> kita bandingkan dengan observasi sebelumnya. Hasilnya: setiap momen dikategorikan
> NAIK / TURUN / STABIL. Ini butuh timestamp yang sudah di-cast ke TimestampType
> — sesuatu yang tidak tersedia di pipeline ETS karena data masih JSON mentah."*

**2. Demo Time Travel (1.5 menit)**
Tunjukkan output `02_silver.py` bagian TIME TRAVEL DEMO:

```
=== History SEBELUM perubahan ===
|version|timestamp          |operation|
|0      |...                |WRITE    |

Distribusi price_category VERSI 0 (sebelum UPDATE):
|BNB_HIGH      |17  |   ← masih "BNB_HIGH"

[TimeTravel] Menerapkan UPDATE: price_category 'BNB_*' → 'BNB_RELABELED'

Distribusi price_category SEKARANG (versi 1):
|BNB_RELABELED |17  |   ← sudah berubah

Distribusi price_category VERSI 0 (sebelum UPDATE):
|BNB_HIGH      |17  |   ← versi lama masih bisa dibaca!
```

Jelaskan:
> *"Ini adalah Time Travel Delta Lake. Kita ubah kolom `price_category` dari 'BNB_HIGH'
> menjadi 'BNB_RELABELED' — simulasi koreksi kategorisasi oleh tim data.
> Meski data sudah diubah (versi 1), versi 0 masih bisa dibaca dengan
> `.option('versionAsOf', 0)`. Di HDFS/JSON ETS, perubahan seperti ini permanen —
> tidak ada cara kembali ke kondisi sebelumnya tanpa backup manual."*

Tunjukkan history tabel:
```
|version|operation|
|1      |UPDATE   |
|0      |WRITE    |
```

**Kalimat kunci untuk dosen:**
> *"Time Travel adalah fitur yang paling membedakan Lakehouse dari pipeline biasa.
> Kita bisa audit: data seperti apa sebelum ada update? Kapan perubahan terjadi?
> Ini penting untuk compliance, debugging, dan rollback saat ada bug di pipeline."*

---

### 👤 Orang 4 — Erlinda Annisa Zahra (5027241108)
**Durasi: 2 menit + Q&A | Komponen: Bonus (+10) + README & Refleksi (10 poin)**

#### Yang Ditunjukkan:

**1. Bonus Schema Evolution +2 (30 detik)**
Tunjukkan output `02_silver.py` bagian BONUS Schema Evolution:
```
[SchemaEvolution] Menambah kolom 'volatility_label' menggunakan mergeSchema...
[SchemaEvolution] ✓ Schema Evolution berhasil — kolom 'volatility_label' ditambahkan
```
> *"Schema Evolution membuktikan bahwa Delta Lake bisa menerima kolom baru tanpa
> drop-and-recreate tabel. Kolom `volatility_label` ditambahkan SETELAH Silver pertama
> kali ditulis. Di HDFS, menambah kolom berarti ingest ulang semua data dari awal."*

**2. Bonus Cross-Source Join +3 (20 detik)**
> *"Tabel `crypto_news_price_join` sudah ditunjukkan tadi — ini sekaligus memenuhi
> bonus cross-source join: Silver API dan Silver RSS digabung menghasilkan insight
> baru yang tidak ada di ETS."*

**3. Bonus Dashboard Flask +5 (1 menit)**
Buka browser ke **http://localhost:5001**:
> *"Dashboard ini membaca langsung dari Gold Delta via PySpark — bukan dari
> `spark_results.json` seperti ETS. Setiap refresh, Flask query ulang tabel Gold.
> Ini membuktikan bahwa Lakehouse bisa menjadi serving layer, bukan hanya storage."*

Tunjukkan di browser:
- Panel harga live (dari `live_api.json`)
- Tabel statistik per koin (dari `gold/crypto_stats`)
- Chart volatilitas per jam (dari `gold/crypto_hourly_volatility`)
- Panel berita per jam (dari `gold/crypto_news_price_join`)

**4. Refleksi Keuntungan Delta Lake (20 detik)**
Bacakan ringkasan dari **bagian 6. Refleksi** di README ini:
> *"Tiga keuntungan nyata dibanding pipeline ETS: pertama, ACID — jika Spark gagal
> di tengah jalan, tidak ada file corrupt. Kedua, Time Travel — bisa audit dan rollback.
> Ketiga, Schema Evolution — kolom baru tidak merusak data lama."*

---

### 📋 Checklist Sebelum Presentasi

```
PIPELINE
[ ] docker compose kafka + hadoop sudah up
[ ] python kafka/producer_api.py jalan (Terminal 1)
[ ] python kafka/consumer_to_hdfs.py jalan (Terminal 2)
[ ] python lakehouse/01_bronze.py --use-local  → selesai tanpa error
[ ] python lakehouse/02_silver.py              → selesai, Time Travel demo terlihat
[ ] python lakehouse/03_gold.py                → selesai, 5 tabel Gold terbentuk
[ ] python dashboard/app_lakehouse.py          → jalan di port 5001

VERIFIKASI OUTPUT KUNCI
[ ] Bronze: kolom _ingested_at dan _source ada di schema output
[ ] Silver: jumlah baris sebelum/sesudah cleaning tercetak di terminal
[ ] Time Travel: perbandingan BNB_HIGH vs BNB_RELABELED terlihat jelas
[ ] Gold [REPRO]: crypto_stats dan crypto_hourly_volatility ada (≥ 1 baris)
[ ] Gold [ENHANCED]: crypto_news_price_join ada (kolom n_news_articles/n_distinct_sources)
[ ] Gold [ENHANCED]: crypto_price_trend ada (kolom trend: NAIK/TURUN/STABIL)
[ ] Schema Evolution: kolom volatility_label muncul di schema Silver
[ ] Dashboard http://localhost:5001 terbuka, panel statistik tidak kosong

BACKUP (jika live demo error)
[ ] Screenshot output terminal sudah ada di lakehouse/images/
[ ] Siap jelaskan dari screenshot jika Spark gagal start saat presentasi
```

---

### ⚡ Tips Menghadapi Pertanyaan Dosen

| Pertanyaan yang Mungkin | Jawaban Singkat |
|---|---|
| *"Kenapa Bronze pakai `append` bukan `overwrite`?"* | Agar re-ingest tidak menghapus batch sebelumnya — Bronze adalah landing zone akumulatif. |
| *"Apakah HDFS kalian langsung dibaca Spark?"* | Di Windows host, hostname internal `namenode` tidak resolvable dari luar container, jadi Bronze baca dari live copy consumer. Data tetap sama karena consumer menulis ke kedua tempat secara sinkron. |
| *"Kenapa ada 2 dashboard?"* | `app.py` milik anggota lain — tidak dimodifikasi agar tidak conflict. `app_lakehouse.py` adalah tambahan kami untuk bonus +5. |
| *"Apa bedanya `change_24h` di ETS vs volatility di Gold Enhanced?"* | ETS: `AVG(ABS(change_24h))` — nilai kumulatif dari API. Gold Enhanced (`crypto_price_trend`): `lag()` — perubahan antar observasi aktual tiap 60 detik. |
| *"Jika ada bug di Silver, bagaimana rollback?"* | `DeltaTable.forPath(spark, path).restoreToVersion(0)` — kembali ke kondisi sebelum bug. Di ETS tidak bisa. |

---

*Dikerjakan oleh kelompok CryptoWatch — Tugas Lanjutan ETS Big Data & Data Lakehouse.*

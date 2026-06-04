# Lakehouse (CryptoWatch) — Delta Lake Medallion Architecture

Modul ini mengimplementasikan peningkatan arsitektur data dari Data Lake tradisional menjadi **Data Lakehouse** menggunakan **Delta Lake** untuk topik CryptoWatch. 

Dengan Delta Lake, pipeline mendapatkan fitur-fitur penting seperti **transaksi ACID, penegakan skema (schema enforcement), dan kemampuan Time Travel (versioning data)**.

---

## 🏗️ Struktur Direktori Lakehouse

```text
lakehouse/
  ├── README_lakehouse.md  ← Dokumentasi ini
  ├── 00_setup.md          ← Langkah setup & instruksi run
  ├── 01_bronze.py         ← Bronze Ingestion (Raw Data)
  ├── 02_silver.py         ← Silver Cleaning (Deduplication + Schema Validation)
  └── 03_gold.py           ← Gold Aggregations (Business-level Analytics)
```

---

## 🎨 Medallion Architecture Layers

### 🟫 1. Bronze Layer (Raw Data Ingestion)
* **Tabel**: `crypto_api`, `crypto_rss`
* **Path**: `./lakehouse_data/bronze/crypto_api` dan `./lakehouse_data/bronze/crypto_rss`
* **Deskripsi**: Menyimpan data mentah (raw) yang di-ingest dari HDFS (`hdfs://localhost:9000/data/crypto/...`) atau folder JSON lokal. Data disimpan persis seperti aslinya dalam format Delta dengan tambahan kolom metadata `ingested_at` dan `source_file`.

### 🥈 2. Silver Layer (Cleaned & Standardized Data)
* **Tabel**: `crypto_api`, `crypto_rss`
* **Path**: `./lakehouse_data/silver/crypto_api` dan `./lakehouse_data/silver/crypto_rss`
* **Deskripsi**: 
  - Melakukan data cleaning: membuang data duplikat (`dropDuplicates`), memfilter nilai null pada kolom krusial (seperti `price_usd` dan `symbol`).
  - Parsing format timestamp ke tipe data `TimestampType` yang standar.
  - Membakukan nama kolom dan tipe data (Schema Enforcement).
  - Melakukan demonstrasi **Delta Time Travel** dengan meng-update data kosong menggunakan nilai default, lalu membandingkan state versi terbaru dengan versi historis (version 0).

### 🥇 3. Gold Layer (Business Analytics & Insights)
* **Tabel**:
  1. `crypto_stats`: Statistik statistik per koin (`avg_price`, `min_price`, `max_price`, dan `std_price` per `symbol`).
  2. `crypto_hourly_volatility`: Rata-rata perubahan persentase harga mutlak per jam (`avg_abs_change`).
  3. `crypto_spike_alerts` (Enhanced): Deteksi anomali harga individual di mana harga menyimpang secara signifikan dari rata-rata historis (Z-Score > 2).
  4. `crypto_news_price_join` (Enhanced): Korelasi harga dan berita dengan melakukan join antara alert lonjakan harga (`crypto_spike_alerts`) dengan berita RSS terdekat dalam window $\pm 1$ jam yang memiliki keyword cocok.
* **Path**: `./lakehouse_data/gold/...`

---

## 🕰️ Demonstrasi Delta Time Travel

Dalam `02_silver.py`, Delta Time Travel didemonstrasikan dengan:
1. Membaca Delta history untuk melihat riwayat modifikasi tabel:
   ```python
   deltaTable.history().select("version", "timestamp", "operation").show()
   ```
2. Meng-update kolom null menjadi nilai default secara langsung pada Delta Table.
3. Melakukan query perbandingan data saat ini dengan versi historis (menggunakan `.option("versionAsOf", 0)`):
   ```python
   # Membaca data versi awal sebelum update dilakukan
   spark.read.format("delta").option("versionAsOf", 0).load(silver_path)
   ```

---

## 🏃 Cara Menjalankan Modul ini

Silakan lihat petunjuk rinci di [00_setup.md](file:///home/zxwf/bigdata-lakehouse-ETS/lakehouse/00_setup.md).
Untuk memverifikasi hasil tabel Gold secara cepat:
```bash
python3 check_gold.py
```

# Setup — Spark + Delta Lake

Berikut adalah petunjuk setup untuk menjalankan modul Lakehouse (Medallion Architecture) pada sistem CryptoWatch.

## 📦 Prasyarat & Dependensi

1. **Python Dependencies**
   Modul ini menggunakan library `delta-spark` dan `pyspark`. Instal semua dependensi dari root repository:
   ```bash
   pip install -r requirements.txt
   ```

2. **Java & Spark Environment**
   Pastikan Java 17 terpasang dan environment variable `JAVA_HOME` telah dikonfigurasi dengan benar.

3. **Delta Lake Setup**
   PySpark secara otomatis akan mengunduh package Delta Lake (`io.delta:delta-spark_2.12:3.1.0`) saat session Spark diinisialisasi melalui helper `configure_spark_with_delta_pip`.

---

## 🏃 Urutan Eksekusi Pipeline Lakehouse

Jalankan script secara berurutan dari root repository:

### Step 1: Ingest ke Bronze Layer
Membaca data mentah dari HDFS (atau local fallback via `--use-local`) dan menyimpannya sebagai tabel Delta Bronze.
* **Menggunakan HDFS (Default)**:
  ```bash
  python3 lakehouse/01_bronze.py
  ```
* **Menggunakan Local Fallback**:
  ```bash
  python3 lakehouse/01_bronze.py --use-local ./sample_json/crypto_api ./sample_json/crypto_rss
  ```

### Step 2: Transformasi & Cleaning ke Silver Layer
Membersihkan data Bronze, memvalidasi schema, melakukan deduplikasi, menyimpan ke Delta Silver, dan mendemonstrasikan **Delta Time Travel**.
```bash
python3 lakehouse/02_silver.py
```

### Step 3: Agregasi & Analisis ke Gold Layer
Melakukan penggabungan data (join) harga & berita berbasis time-window, mendeteksi anomali (spike alerts), serta menghitung statistik volatilitas hourly.
```bash
python3 lakehouse/03_gold.py
```

---

## 🔍 Cara Verifikasi & Melihat Tabel Gold

Gunakan script pembantu `check_gold.py` untuk melihat isi tabel Delta Gold secara langsung:
```bash
python3 check_gold.py
```
Tabel Delta disimpan secara lokal di bawah direktori `./lakehouse_data/`:
- **Bronze**: `./lakehouse_data/bronze/`
- **Silver**: `./lakehouse_data/silver/`
- **Gold**: `./lakehouse_data/gold/`

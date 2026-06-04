"""
02_silver.py — Silver Layer Cleaning + Time Travel Demo (CryptoWatch)
======================================================================
Membaca Bronze Delta layer, melakukan minimal 3 transformasi cleaning
yang relevan dengan domain CryptoWatch, lalu menyimpan ke Silver Delta layer.

Transformasi yang dilakukan (API):
    1. Hapus duplikat berdasarkan (symbol, timestamp) — data Kafka bisa double-consume
    2. Cast kolom timestamp: string ISO8601 → TimestampType agar fungsi temporal bisa dipakai
    3. Ekstrak kolom jam (hour) dari timestamp — memudahkan analisis pola per jam
    4. Filter harga tidak valid: price_usd NULL atau ≤ 0 — data corrupt dari API
    5. Isi change_24h NULL dengan 0.0 — CoinGecko kadang mengembalikan null saat market tutup

Transformasi yang dilakukan (RSS):
    1. Hapus duplikat berdasarkan url_hash — consumer bisa kirim artikel yang sama
    2. Filter judul kosong / null — artikel tanpa judul tidak berguna untuk analisis
    3. Standarisasi kolom source: lowercase dan strip whitespace
    4. Cast timestamp: string → TimestampType
    5. Ekstrak kolom hour dari timestamp

Output:
    ./lakehouse_data/silver/crypto_api  — data harga bersih
    ./lakehouse_data/silver/crypto_rss  — data berita bersih

Bonus (Schema Evolution):
    Kolom baru `price_category` ditambahkan ke Silver API menggunakan mergeSchema.

Demonstrasi Time Travel:
    Script ini juga menjalankan demo Time Travel setelah Silver selesai dibuat.

Cara menjalankan:
    python lakehouse/02_silver.py

# [M Faqih Ridho — 5027241123]: implementasi Silver layer dan Time Travel demo.
"""

import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from hdfs import InsecureClient
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable


# ---------------------------------------------------------------------------
# Bootstrap lingkungan Windows: hadoop.dll di PATH + stdout UTF-8
# ---------------------------------------------------------------------------
def _bootstrap_windows_env() -> None:
    if os.name == "nt":
        hadoop_bin = os.path.join(os.environ.get("HADOOP_HOME", r"C:\hadoop"), "bin")
        if os.path.isdir(hadoop_bin) and hadoop_bin.lower() not in os.environ.get("PATH", "").lower():
            os.environ["PATH"] = hadoop_bin + os.pathsep + os.environ.get("PATH", "")
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except Exception:
            pass


_bootstrap_windows_env()


# ---------------------------------------------------------------------------
# Helper: upload folder Delta Lake ke HDFS via WebHDFS
# ---------------------------------------------------------------------------
def upload_delta_to_hdfs(local_path: str, hdfs_path: str, label: str) -> bool:
    from pathlib import Path as _Path
    local = _Path(local_path)
    if not local.exists():
        print(f"[HDFS] {label}: folder lokal tidak ditemukan — skip upload.")
        return False
    try:
        client = InsecureClient(HDFS_WEBUI, user=HDFS_USER)
        try:
            client.delete(hdfs_path, recursive=True)
        except Exception:
            pass
        client.makedirs(hdfs_path)
        n_files = 0
        for file in local.rglob("*"):
            if not file.is_file():
                continue
            rel = file.relative_to(local)
            hdfs_file = f"{hdfs_path}/{rel.as_posix()}"
            hdfs_dir = "/".join(hdfs_file.split("/")[:-1])
            try:
                client.makedirs(hdfs_dir)
            except Exception:
                pass
            with open(file, "rb") as f:
                client.write(hdfs_file, data=f.read(), overwrite=True)
            n_files += 1
        print(f"[HDFS] ✓ {label} → {hdfs_path} ({n_files} file diupload)")
        return True
    except Exception as e:
        print(f"[HDFS] Gagal upload {label} ke HDFS: {e}")
        return False


# ---------------------------------------------------------------------------
# Konfigurasi path
# ---------------------------------------------------------------------------
HDFS_NAMENODE   = "hdfs://namenode:8020"
HDFS_WEBUI      = "http://localhost:9870"
HDFS_USER       = "root"

BRONZE_API_PATH = "./lakehouse_data/bronze/crypto_api"
BRONZE_RSS_PATH = "./lakehouse_data/bronze/crypto_rss"

SILVER_API_PATH = "./lakehouse_data/silver/crypto_api"
SILVER_RSS_PATH = "./lakehouse_data/silver/crypto_rss"

HDFS_SILVER_API = "/data/crypto/silver/crypto_api"
HDFS_SILVER_RSS = "/data/crypto/silver/crypto_rss"


# ---------------------------------------------------------------------------
# SparkSession dengan Delta Lake
# ---------------------------------------------------------------------------
def build_spark(app_name: str = "Silver-CryptoWatch") -> SparkSession:
    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Izinkan mergeSchema saat write Delta
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
    )
    spark = configure_spark_with_delta_pip(
        builder,
        extra_packages=["io.delta:delta-spark_2.12:3.1.0"]
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------------------------------------------------------------------------
# Cleaning Bronze API → Silver API
# ---------------------------------------------------------------------------
def clean_api(spark: SparkSession) -> DataFrame:
    """
    Membaca Bronze API dan melakukan 5 transformasi cleaning.
    Returns DataFrame Silver yang sudah bersih.
    """
    print(f"\n[Silver] Membaca Bronze API dari: {BRONZE_API_PATH}")
    bronze_df = spark.read.format("delta").load(BRONZE_API_PATH)
    n_raw = bronze_df.count()
    print(f"[Silver] Bronze API: {n_raw} baris (sebelum cleaning)")

    # ── Transformasi 1: Hapus duplikat (symbol, timestamp) ────────────────
    # Justifikasi: Consumer Kafka bisa mengkonsumsi offset yang sama dua kali
    # pada restart, menyebabkan duplikat yang akan merusak agregasi statistik.
    dedup_cols = [c for c in ["symbol", "timestamp"] if c in bronze_df.columns]
    df = bronze_df.dropDuplicates(dedup_cols) if dedup_cols else bronze_df
    n_after_dedup = df.count()
    print(f"[Silver] Setelah hapus duplikat   : {n_after_dedup} baris "
          f"(−{n_raw - n_after_dedup} duplikat dihapus)")

    # ── Transformasi 2: Cast timestamp String → TimestampType ─────────────
    # Justifikasi: Timestamp yang tersimpan sebagai string tidak bisa dipakai
    # untuk Window Functions (lag, rolling avg) dan fungsi temporal (hour, date_trunc).
    if "timestamp" in df.columns:
        df = df.withColumn("timestamp", F.to_timestamp(F.col("timestamp")))

    # ── Transformasi 3: Ekstrak kolom jam dari timestamp ──────────────────
    # Justifikasi: Mempermudah analisis pola volatilitas per jam tanpa perlu
    # re-compute setiap kali query dijalankan.
    if "timestamp" in df.columns:
        df = df.withColumn("hour_utc", F.hour(F.col("timestamp")))

    # ── Transformasi 4: Filter harga tidak valid ──────────────────────────
    # Justifikasi: Harga NULL atau ≤ 0 adalah data corrupt dari API (timeout,
    # error parsing). Data ini akan mengacaukan perhitungan avg, stddev, z-score.
    n_before_filter = df.count()
    if "price_usd" in df.columns:
        df = df.filter(
            F.col("price_usd").isNotNull() & (F.col("price_usd") > 0)
        )
    n_after_filter = df.count()
    print(f"[Silver] Setelah filter harga valid: {n_after_filter} baris "
          f"(−{n_before_filter - n_after_filter} baris harga invalid)")

    # ── Transformasi 5: Isi change_24h NULL dengan 0.0 ────────────────────
    # Justifikasi: CoinGecko mengembalikan null untuk change_24h saat market
    # baru dibuka (< 24 jam data tersedia). NULL pada kolom numerik akan
    # diabaikan oleh avg() sehingga representasi lebih akurat jika diisi 0.
    if "change_24h" in df.columns:
        df = df.fillna({"change_24h": 0.0})

    # ── Bonus: Tambahkan kolom derived price_category ─────────────────────
    # Kategorisasi harga BTC/ETH/BNB berdasarkan level psikologis pasar.
    # Kolom ini TIDAK ada di Bronze — demonstrasi schema enrichment.
    if "price_usd" in df.columns and "symbol" in df.columns:
        df = df.withColumn(
            "price_category",
            F.when(
                (F.col("symbol") == "BTC") & (F.col("price_usd") >= 70000), "BTC_HIGH"
            ).when(
                (F.col("symbol") == "BTC") & (F.col("price_usd") >= 60000), "BTC_MID"
            ).when(
                (F.col("symbol") == "BTC"), "BTC_LOW"
            ).when(
                (F.col("symbol") == "ETH") & (F.col("price_usd") >= 3500), "ETH_HIGH"
            ).when(
                (F.col("symbol") == "ETH") & (F.col("price_usd") >= 2500), "ETH_MID"
            ).when(
                (F.col("symbol") == "ETH"), "ETH_LOW"
            ).when(
                (F.col("symbol") == "BNB") & (F.col("price_usd") >= 500), "BNB_HIGH"
            ).otherwise("OTHER").cast(StringType())
        )

    return df


# ---------------------------------------------------------------------------
# Cleaning Bronze RSS → Silver RSS
# ---------------------------------------------------------------------------
def clean_rss(spark: SparkSession) -> DataFrame:
    """
    Membaca Bronze RSS dan melakukan 5 transformasi cleaning.
    Returns DataFrame Silver yang sudah bersih.
    """
    print(f"\n[Silver] Membaca Bronze RSS dari: {BRONZE_RSS_PATH}")
    bronze_df = spark.read.format("delta").load(BRONZE_RSS_PATH)
    n_raw = bronze_df.count()
    print(f"[Silver] Bronze RSS: {n_raw} baris (sebelum cleaning)")

    # ── Transformasi 1: Hapus duplikat berdasarkan url_hash ──────────────
    # Justifikasi: Producer RSS melakukan polling tiap 5 menit — ada kemungkinan
    # artikel yang sama muncul di dua batch berbeda sebelum seen-set ter-update.
    dedup_cols = [c for c in ["url_hash", "link"] if c in bronze_df.columns]
    df = bronze_df.dropDuplicates(dedup_cols) if dedup_cols else bronze_df
    n_after_dedup = df.count()
    print(f"[Silver] Setelah hapus duplikat   : {n_after_dedup} baris "
          f"(−{n_raw - n_after_dedup} duplikat dihapus)")

    # ── Transformasi 2: Filter artikel tanpa judul ────────────────────────
    # Justifikasi: Artikel tanpa judul tidak bisa dipakai untuk analisis teks
    # (word frequency, keyword detection). Data ini juga mengindikasikan
    # feed yang tidak ter-parse dengan benar.
    n_before = df.count()
    if "title" in df.columns:
        df = df.filter(
            F.col("title").isNotNull() & (F.trim(F.col("title")) != "")
        )
    n_after = df.count()
    print(f"[Silver] Setelah filter judul kosong: {n_after} baris "
          f"(−{n_before - n_after} artikel tanpa judul)")

    # ── Transformasi 3: Standarisasi kolom source (lowercase + trim) ──────
    # Justifikasi: Nilai source bisa datang sebagai "CoinDesk", "coindesk ",
    # "COINDESK" — perlu diseragamkan agar GROUP BY source akurat.
    if "source" in df.columns:
        df = df.withColumn("source", F.lower(F.trim(F.col("source"))))

    # ── Transformasi 4: Cast timestamp → TimestampType ────────────────────
    # Justifikasi: Sama seperti API — diperlukan untuk Window Functions.
    if "timestamp" in df.columns:
        df = df.withColumn("timestamp", F.to_timestamp(F.col("timestamp")))

    # ── Transformasi 5: Ekstrak kolom jam dari timestamp ─────────────────
    # Justifikasi: Mempermudah join dengan Silver API saat membuat Gold table
    # "crypto_news_price_join" (join berdasarkan window waktu per jam).
    if "timestamp" in df.columns:
        df = df.withColumn("hour_utc", F.hour(F.col("timestamp")))

    return df


# ---------------------------------------------------------------------------
# Tulis Silver
# ---------------------------------------------------------------------------
def write_silver(df: DataFrame, dest_path: str, label: str) -> None:
    n = df.count()
    os.makedirs(os.path.dirname(dest_path) if os.path.dirname(dest_path) else ".", exist_ok=True)
    (
        df.write
        .format("delta")
        .mode("overwrite")
        # mergeSchema=true untuk mengakomodasi kolom baru (bonus schema evolution)
        .option("mergeSchema", "true")
        .save(dest_path)
    )
    print(f"[Silver] ✓ Tulis {n} baris Silver {label} -> {dest_path}")


# ---------------------------------------------------------------------------
# Demonstrasi Time Travel
# ---------------------------------------------------------------------------
def demo_time_travel(spark: SparkSession, silver_path: str, label: str) -> None:
    """
    Demonstrasi Time Travel Delta Lake:
        1. Tampilkan history versi tabel (version 0 = hasil WRITE awal)
        2. Lakukan UPDATE yang menghasilkan perubahan nyata dan terukur
        3. Bandingkan count/distribusi SEKARANG vs VERSI 0 — perbedaan harus terlihat

    Strategi UPDATE yang selalu menghasilkan perubahan terlihat:
        - Silver API  : update price_category koin BNB → "BNB_RELABELED"
                        (semua baris BNB pasti ada karena ada di dummy data)
        - Silver RSS  : update source "coindesk" → "coindesk_archived"
                        (coindesk selalu ada di dummy data)
    """
    print(f"\n{'='*60}")
    print(f"  TIME TRAVEL DEMO — Silver {label}")
    print(f"{'='*60}")

    dt = DeltaTable.forPath(spark, silver_path)

    # 1. Versi awal — history sebelum perubahan
    print(f"\n[TimeTravel] === History SEBELUM perubahan ===")
    dt.history().select("version", "timestamp", "operation").show(5, truncate=False)

    # 2. Catat versi saat ini (sebelum UPDATE)
    history_df = dt.history()
    latest_version = history_df.agg(F.max("version")).collect()[0][0]
    version_before = int(latest_version)
    print(f"[TimeTravel] Versi sebelum UPDATE: {version_before}")

    # 3. Hitung baris sebelum UPDATE (untuk perbandingan)
    df_before = spark.read.format("delta").option("versionAsOf", version_before).load(silver_path)

    if label == "API" and "price_category" in df_before.columns:
        # Tunjukkan distribusi SEBELUM
        print(f"\n[TimeTravel] Distribusi price_category VERSI {version_before} (sebelum UPDATE):")
        df_before.groupBy("price_category").count().orderBy("price_category").show(truncate=False)
        n_bnb_before = df_before.filter(F.col("price_category").startswith("BNB")).count()
        print(f"[TimeTravel] Jumlah baris BNB sebelum relabeling: {n_bnb_before}")

        # UPDATE: relabel semua BNB ke "BNB_RELABELED" — simulasi koreksi kategorisasi
        print(f"\n[TimeTravel] Menerapkan UPDATE: price_category 'BNB_*' → 'BNB_RELABELED'")
        dt.update(
            condition="price_category LIKE 'BNB%'",
            set={"price_category": "'BNB_RELABELED'"}
        )
        print(f"[TimeTravel] UPDATE selesai.")

        # Versi baru setelah UPDATE
        version_after = version_before + 1

        # History setelah UPDATE
        print(f"\n[TimeTravel] === History SESUDAH UPDATE ===")
        dt.history().select("version", "timestamp", "operation").show(5, truncate=False)

        # Perbandingan distribusi SEKARANG vs SEBELUM
        print(f"\n[TimeTravel] Distribusi price_category SEKARANG (versi {version_after}):")
        spark.read.format("delta").load(silver_path) \
            .groupBy("price_category").count().orderBy("price_category") \
            .show(truncate=False)

        print(f"\n[TimeTravel] Distribusi price_category VERSI {version_before} (sebelum UPDATE):")
        spark.read.format("delta").option("versionAsOf", version_before).load(silver_path) \
            .groupBy("price_category").count().orderBy("price_category") \
            .show(truncate=False)

        print(f"\n[TimeTravel] ✓ Perbedaan jelas: versi {version_before} masih punya 'BNB_HIGH',")
        print(f"             versi {version_after} sudah berubah menjadi 'BNB_RELABELED'")

    elif label == "RSS" and "source" in df_before.columns:
        # Tunjukkan distribusi SEBELUM
        print(f"\n[TimeTravel] Distribusi source VERSI {version_before} (sebelum UPDATE):")
        df_before.groupBy("source").count().orderBy("source").show(truncate=False)

        # UPDATE: arsipkan artikel coindesk — simulasi proses maintenance
        print(f"\n[TimeTravel] Menerapkan UPDATE: source 'coindesk' → 'coindesk_archived'")
        dt.update(
            condition="source = 'coindesk'",
            set={"source": "'coindesk_archived'"}
        )
        print(f"[TimeTravel] UPDATE selesai.")

        version_after = version_before + 1

        # History setelah UPDATE
        print(f"\n[TimeTravel] === History SESUDAH UPDATE ===")
        dt.history().select("version", "timestamp", "operation").show(5, truncate=False)

        # Perbandingan
        print(f"\n[TimeTravel] Distribusi source SEKARANG (versi {version_after}):")
        spark.read.format("delta").load(silver_path) \
            .groupBy("source").count().orderBy("source") \
            .show(truncate=False)

        print(f"\n[TimeTravel] Distribusi source VERSI {version_before} (sebelum UPDATE):")
        spark.read.format("delta").option("versionAsOf", version_before).load(silver_path) \
            .groupBy("source").count().orderBy("source") \
            .show(truncate=False)

        print(f"\n[TimeTravel] ✓ Perbedaan jelas: versi {version_before} masih punya 'coindesk',")
        print(f"             versi {version_after} sudah berubah menjadi 'coindesk_archived'")

    else:
        # Fallback generik: tambahkan kolom audit dan overwrite
        print(f"\n[TimeTravel] Menerapkan perubahan: tambah kolom 'reviewed' = true")
        df_current = spark.read.format("delta").load(silver_path)
        df_updated = df_current.withColumn("reviewed", F.lit(True))
        df_updated.write.format("delta").mode("overwrite") \
            .option("mergeSchema", "true").save(silver_path)

        version_after = version_before + 1
        print(f"\n[TimeTravel] History setelah perubahan:")
        DeltaTable.forPath(spark, silver_path).history() \
            .select("version", "timestamp", "operation").show(5, truncate=False)

        print(f"\n[TimeTravel] Jumlah kolom SEKARANG: "
              f"{len(spark.read.format('delta').load(silver_path).columns)}")
        print(f"[TimeTravel] Jumlah kolom VERSI {version_before}: "
              f"{len(spark.read.format('delta').option('versionAsOf', version_before).load(silver_path).columns)}")

    print(f"\n[TimeTravel] ✓ Time Travel demo selesai untuk Silver {label}")


# ---------------------------------------------------------------------------
# Bonus: Schema Evolution Demo
# ---------------------------------------------------------------------------
def demo_schema_evolution(spark: SparkSession) -> None:
    """
    Demonstrasi Schema Evolution: menambahkan kolom baru `volatility_label`
    ke Silver API menggunakan mergeSchema. Kolom ini tidak ada di versi awal.
    """
    print(f"\n{'='*60}")
    print("  BONUS: Schema Evolution Demo")
    print(f"{'='*60}")

    df = spark.read.format("delta").load(SILVER_API_PATH)

    if "change_24h" in df.columns:
        # Tambahkan kolom baru berdasarkan nilai change_24h
        df_new = df.withColumn(
            "volatility_label",
            F.when(F.abs(F.col("change_24h")) > 5.0, "HIGH_VOLATILITY")
             .when(F.abs(F.col("change_24h")) > 2.0, "MID_VOLATILITY")
             .otherwise("LOW_VOLATILITY")
        )

        print("[SchemaEvolution] Menambah kolom 'volatility_label' menggunakan mergeSchema...")
        (
            df_new.write
            .format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")  # ← kunci schema evolution
            .save(SILVER_API_PATH)
        )

        print("[SchemaEvolution] Schema Silver API setelah penambahan kolom:")
        spark.read.format("delta").load(SILVER_API_PATH).printSchema()

        print("[SchemaEvolution] Distribusi volatility_label:")
        spark.read.format("delta").load(SILVER_API_PATH) \
            .groupBy("volatility_label").count() \
            .orderBy("volatility_label") \
            .show(truncate=False)

        print("[SchemaEvolution] ✓ Schema Evolution berhasil — kolom 'volatility_label' ditambahkan")
    else:
        print("[SchemaEvolution] Kolom change_24h tidak ditemukan — skip.")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    print("=" * 60)
    print("  Silver Layer Cleaning — CryptoWatch")
    print(f"  Waktu mulai: {datetime.now(timezone.utc).isoformat()}")
    print("=" * 60)

    # Validasi Bronze sudah ada
    if not os.path.exists(BRONZE_API_PATH) and not os.path.exists(BRONZE_RSS_PATH):
        print("[Silver] ERROR: Bronze layer tidak ditemukan.")
        print("  → Jalankan dulu: python lakehouse/01_bronze.py")
        sys.exit(1)

    spark = build_spark()

    try:
        # ── Cleaning API ──────────────────────────────────────────────────
        if os.path.exists(BRONZE_API_PATH):
            df_silver_api = clean_api(spark)
            write_silver(df_silver_api, SILVER_API_PATH, "API")
        else:
            print(f"[Silver] Bronze API tidak ada di {BRONZE_API_PATH} — dilewati.")
            df_silver_api = None

        # ── Cleaning RSS ──────────────────────────────────────────────────
        if os.path.exists(BRONZE_RSS_PATH):
            df_silver_rss = clean_rss(spark)
            write_silver(df_silver_rss, SILVER_RSS_PATH, "RSS")
        else:
            print(f"[Silver] Bronze RSS tidak ada di {BRONZE_RSS_PATH} — dilewati.")
            df_silver_rss = None

        # ── Summary Silver ────────────────────────────────────────────────
        print("\n" + "=" * 60)
        print("  SUMMARY Silver Layer")
        print("=" * 60)
        if os.path.exists(SILVER_API_PATH):
            n_api = spark.read.format("delta").load(SILVER_API_PATH).count()
            print(f"  Silver API : {n_api} baris di {SILVER_API_PATH}")
            print("\n[Silver] Preview Silver API:")
            spark.read.format("delta").load(SILVER_API_PATH).show(5, truncate=True)
        if os.path.exists(SILVER_RSS_PATH):
            n_rss = spark.read.format("delta").load(SILVER_RSS_PATH).count()
            print(f"  Silver RSS : {n_rss} baris di {SILVER_RSS_PATH}")
            print("\n[Silver] Preview Silver RSS:")
            spark.read.format("delta").load(SILVER_RSS_PATH).show(5, truncate=True)

        # ── Upload Silver ke HDFS ─────────────────────────────────────────
        print("\n[Silver] Mengupload Delta Lake ke HDFS...")
        upload_delta_to_hdfs(SILVER_API_PATH, HDFS_SILVER_API, "Silver API")
        upload_delta_to_hdfs(SILVER_RSS_PATH, HDFS_SILVER_RSS, "Silver RSS")

        # ── Time Travel Demo ──────────────────────────────────────────────
        if os.path.exists(SILVER_API_PATH):
            demo_time_travel(spark, SILVER_API_PATH, "API")

        if os.path.exists(SILVER_RSS_PATH):
            demo_time_travel(spark, SILVER_RSS_PATH, "RSS")

        # ── Schema Evolution Demo (Bonus +2) ─────────────────────────────
        if os.path.exists(SILVER_API_PATH):
            demo_schema_evolution(spark)

    finally:
        spark.stop()

    print("\n[Silver] Done.")


if __name__ == "__main__":
    main()

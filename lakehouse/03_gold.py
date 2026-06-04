"""
03_gold.py — Gold Layer Aggregation + Enhanced Analysis (CryptoWatch)
======================================================================
Membaca Silver Delta layer (API + RSS), menghasilkan minimal 3 tabel Gold:
    - 2 tabel Reproduksi analisis ETS lama (stat_per_coin, hourly_volatility)
    - 1 tabel Enhanced yang TIDAK bisa dibuat di ETS (spike_alerts + news_join)

Daftar Gold tables:
    ./lakehouse_data/gold/crypto_stats           — REPRO: avg/min/max/stddev per simbol
    ./lakehouse_data/gold/crypto_hourly_volatility — REPRO: avg |pct_change| per jam
    ./lakehouse_data/gold/crypto_spike_alerts    — ENHANCED: anomali harga (z-score > 2)
    ./lakehouse_data/gold/crypto_news_price_join — ENHANCED (bonus): join RSS + spike

Mengapa Gold bisa melakukan lebih dari analisis ETS?
    Di ETS, Spark membaca JSON mentah — timestamp masih string, ada duplikat,
    change_24h bisa null. Di sini, Silver sudah bersih: timestamp bertipe
    TimestampType, tanpa duplikat, change_24h terisi — sehingga Window Functions
    (lag, partitionBy) dan cross-source join bisa berjalan akurat.

Cara menjalankan:
    python lakehouse/03_gold.py

# [Ahmad Yazid Arifuddin — 5027241040]: implementasi Gold layer - Reporduksi.
# [Ahmad Wildan Fawwaz — 5027241001]: implementasi Gold layer - Enhanced.
"""

import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from hdfs import InsecureClient
from pyspark.sql import Window
from delta import configure_spark_with_delta_pip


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
HDFS_NAMENODE      = "hdfs://namenode:8020"
HDFS_WEBUI         = "http://localhost:9870"
HDFS_USER          = "root"
HDFS_GOLD_DIR      = "/data/crypto/gold"

SILVER_API_PATH    = "./lakehouse_data/silver/crypto_api"
SILVER_RSS_PATH    = "./lakehouse_data/silver/crypto_rss"
GOLD_DIR           = "./lakehouse_data/gold"


# ---------------------------------------------------------------------------
# SparkSession dengan Delta Lake
# ---------------------------------------------------------------------------
def build_spark(app_name: str = "Gold-CryptoWatch") -> SparkSession:
    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(
        builder,
        extra_packages=["io.delta:delta-spark_2.12:3.1.0"]
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------------------------------------------------------------------------
# Helper: tulis Gold table
# ---------------------------------------------------------------------------
def write_gold(df: DataFrame, name: str, show_rows: int = 10) -> None:
    path = os.path.join(GOLD_DIR, name)
    os.makedirs(path, exist_ok=True)
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .save(path)
    )
    n = df.count()
    print(f"\n[Gold] ✓ Tulis '{name}': {n} baris -> {path}")
    df.show(show_rows, truncate=False)


# ---------------------------------------------------------------------------
# GOLD 1 (REPRO): crypto_stats
# Mereproduksi analisis_1 dari spark/analysis.py — statistik per simbol
# Perbedaan: di ETS, data bisa mengandung duplikat + tipe data tidak konsisten.
# Di sini, Silver sudah bersih → stddev dan avg lebih akurat.
# ---------------------------------------------------------------------------
def gold_crypto_stats(df_api: DataFrame) -> DataFrame:
    """
    Statistik harga per koin: count, avg, min, max, stddev, avg_change_24h.
    Reproduksi analisis_1_stats_per_coin dari spark/analysis.py ETS.
    """
    print("\n[Gold] Membuat gold/crypto_stats (REPRO analisis ETS)...")
    stats = (
        df_api
        .groupBy("symbol")
        .agg(
            F.count("*").alias("n_records"),
            F.round(F.avg("price_usd"), 2).alias("avg_price_usd"),
            F.round(F.min("price_usd"), 2).alias("min_price_usd"),
            F.round(F.max("price_usd"), 2).alias("max_price_usd"),
            F.round(F.stddev("price_usd"), 4).alias("stddev_price_usd"),
            F.round(F.avg("change_24h"), 3).alias("avg_change_24h_pct"),
            F.round(F.avg("price_idr"), 0).alias("avg_price_idr"),
        )
        .orderBy(F.desc("avg_price_usd"))
    )
    return stats


# ---------------------------------------------------------------------------
# GOLD 2 (REPRO): crypto_hourly_volatility
# Mereproduksi analisis_2 dari spark/analysis.py — volatilitas per jam.
# Metode SAMA dengan ETS: AVG(ABS(change_24h)) per jam. Bedanya hanya pada
# kualitas input (Silver bersih) sehingga agregat lebih akurat.
# ---------------------------------------------------------------------------
def gold_hourly_volatility(df_api: DataFrame) -> DataFrame:
    """
    REPRO analisis_2 ETS: volatilitas per jam = AVG(ABS(change_24h)).

    Mereproduksi metode ETS (spark/analysis.py::analisis_2_volatility_by_hour)
    secara SETIA — yaitu rata-rata |change_24h| per jam — namun dijalankan di
    atas Silver yang sudah bersih (tanpa duplikat, timestamp ter-cast) sehingga
    agregat lebih akurat dibanding ETS yang membaca JSON mentah.

    Catatan: versi berbasis lag() (perubahan antar observasi) sengaja TIDAK
    dipakai di sini agar tabel ini tetap menjadi reproduksi murni. Analisis
    lag() disediakan terpisah di tabel ENHANCED gold/crypto_price_trend.
    """
    print("\n[Gold] Membuat gold/crypto_hourly_volatility (REPRO analisis_2 ETS)...")

    if "hour_utc" not in df_api.columns:
        if "timestamp" in df_api.columns:
            df_api = df_api.withColumn("hour_utc", F.hour(F.col("timestamp")))
        else:
            print("[Gold] Kolom hour_utc/timestamp tidak ditemukan — skip hourly_volatility.")
            return df_api.limit(0)

    vol = (
        df_api
        .filter(F.col("change_24h").isNotNull())
        .groupBy("hour_utc")
        .agg(
            F.round(F.avg(F.abs(F.col("change_24h"))), 4).alias("avg_abs_pct_change"),
            F.round(F.max(F.abs(F.col("change_24h"))), 4).alias("max_abs_pct_change"),
            F.round(F.stddev("price_usd"), 2).alias("stddev_price_usd"),
            F.count("*").alias("n_observations"),
        )
        .orderBy("hour_utc")
    )
    return vol


# ---------------------------------------------------------------------------
# GOLD 3 (ENHANCED): crypto_spike_alerts
# Deteksi anomali harga menggunakan z-score.
# TIDAK bisa dilakukan di ETS karena: (a) duplikat mempengaruhi baseline
# statistik, (b) stddev tidak akurat jika data type belum di-cast.
# Di Silver yang bersih, stddev dan mean per simbol akurat → z-score valid.
# ---------------------------------------------------------------------------
def gold_spike_alerts(df_api: DataFrame) -> DataFrame:
    """
    Deteksi kejadian anomali harga: baris di mana harga menyimpang > 2× stddev
    dari rata-rata per simbol (z-score > 2 atau < -2).

    Z-score = (price - mean_price) / std_price

    Mengapa ini Enhanced:
    - Membutuhkan Silver yang bersih (tanpa duplikat, cast type benar)
    - Menggunakan self-join DataFrame untuk hitung baseline statistik
    - Menggunakan derived metric yang tidak tersedia di field API mentah
    """
    print("\n[Gold] Membuat gold/crypto_spike_alerts (ENHANCED: anomaly detection)...")

    # Hitung baseline statistik per simbol dari seluruh Silver
    baseline = df_api.groupBy("symbol").agg(
        F.avg("price_usd").alias("mean_price"),
        F.stddev("price_usd").alias("std_price"),
    )

    # Join dan hitung z-score
    spike_df = (
        df_api
        .join(baseline, on="symbol", how="inner")
        .withColumn(
            "z_score",
            F.when(
                F.col("std_price").isNotNull() & (F.col("std_price") > 0),
                (F.col("price_usd") - F.col("mean_price")) / F.col("std_price")
            ).otherwise(0.0)
        )
        .filter(F.abs(F.col("z_score")) > 2.0)
        .select(
            "symbol", "price_usd", "timestamp",
            F.round("z_score", 4).alias("z_score"),
            F.round("mean_price", 2).alias("mean_price"),
            F.round("std_price", 4).alias("std_price"),
            F.when(F.col("z_score") > 0, "SPIKE_UP").otherwise("SPIKE_DOWN").alias("spike_direction"),
        )
        .orderBy(F.abs(F.col("z_score")).desc())
    )

    n = spike_df.count()
    print(f"[Gold] Ditemukan {n} kejadian anomali harga (|z_score| > 2)")
    return spike_df


# ---------------------------------------------------------------------------
# GOLD 4 (ENHANCED + Bonus +3): crypto_news_price_join
# Cross-source join Silver API (price spikes) + Silver RSS (news articles)
# berdasarkan window waktu 1 jam sebelum/sesudah kejadian spike.
#
# Mengapa tidak ada di ETS:
# - ETS tidak melakukan cross-source join sama sekali
# - Join berbasis window waktu membutuhkan timestamp yang sudah di-cast ke
#   TimestampType — di Bronze, timestamp masih string
# - Insight yang dihasilkan (berapa berita muncul menjelang spike harga)
#   adalah pertanyaan bisnis baru yang tidak dijawab di analisis ETS
# ---------------------------------------------------------------------------
def gold_news_price_join(
    spark: SparkSession,
    df_spikes: DataFrame,
    df_rss: DataFrame,
) -> DataFrame:
    """
    Join Silver RSS + Gold spike alerts:
    Untuk setiap kejadian spike harga, hitung berapa artikel berita yang
    muncul dalam window ±1 jam di sekitar timestamp spike tersebut.

    Pendekatan:
        - Ekstrak jam dari timestamp spike dan jam dari timestamp RSS
        - Join berdasarkan (hour_utc) — window kasar 1 jam
        - Hitung jumlah artikel per kejadian spike
    """
    print("\n[Gold] Membuat gold/crypto_news_price_join (ENHANCED + bonus cross-source)...")

    # Volume berita per jam SELALU dihitung lebih dulu, dengan nama kolom yang
    # konsisten (n_news_articles, n_distinct_sources). Ini memastikan skema
    # tabel Gold tetap sama baik saat ada spike maupun tidak — penting agar
    # konsumen hilir (dashboard) tidak rusak karena nama kolom berubah.
    rss_with_hour = df_rss
    if "hour_utc" not in rss_with_hour.columns:
        rss_with_hour = rss_with_hour.withColumn("hour_utc", F.hour(F.col("timestamp")))

    news_vol = (
        rss_with_hour
        .groupBy("hour_utc")
        .agg(
            F.count("*").alias("n_news_articles"),
            F.countDistinct("source").alias("n_distinct_sources"),
        )
    )

    if df_spikes.count() == 0:
        print("[Gold] Tidak ada spike — tabel berisi volume berita per jam "
              "(skema kolom konsisten dengan kasus ada-spike).")
        return news_vol.orderBy("hour_utc")

    # Ekstrak jam dari spike jika belum ada
    spikes_with_hour = df_spikes
    if "hour_utc" not in spikes_with_hour.columns:
        spikes_with_hour = spikes_with_hour.withColumn(
            "hour_utc", F.hour(F.col("timestamp"))
        )

    # Join spike dengan volume berita per jam yang sama
    joined = (
        spikes_with_hour
        .join(news_vol, on="hour_utc", how="left")
        .select(
            "symbol",
            "price_usd",
            "timestamp",
            "z_score",
            "spike_direction",
            "hour_utc",
            F.coalesce(F.col("n_news_articles"), F.lit(0)).alias("n_news_articles"),
            F.coalesce(F.col("n_distinct_sources"), F.lit(0)).alias("n_distinct_sources"),
        )
        .orderBy(F.abs(F.col("z_score")).desc())
    )

    return joined


# ---------------------------------------------------------------------------
# Bonus: gold_price_trend (Window Function — lag comparison)
# Tren harga per simbol: apakah naik atau turun dari observasi sebelumnya
# ---------------------------------------------------------------------------
def gold_price_trend(df_api: DataFrame) -> DataFrame:
    """
    Analisis tren harga menggunakan Window Function lag().
    Mengklasifikasikan setiap observasi sebagai NAIK / TURUN / STABIL
    relatif terhadap observasi sebelumnya.

    Tidak bisa dilakukan di ETS karena lag() membutuhkan timestamp yang
    sudah diurutkan dengan benar sebagai TimestampType.
    """
    print("\n[Gold] Membuat gold/crypto_price_trend (ENHANCED: Window Function lag)...")

    if "timestamp" not in df_api.columns:
        return df_api.limit(0)

    w = Window.partitionBy("symbol").orderBy("timestamp")

    trend = (
        df_api
        .withColumn("prev_price", F.lag("price_usd", 1).over(w))
        .withColumn(
            "price_change_pct",
            F.when(
                F.col("prev_price").isNotNull() & (F.col("prev_price") > 0),
                F.round(
                    (F.col("price_usd") - F.col("prev_price")) / F.col("prev_price") * 100,
                    4
                )
            ).otherwise(None)
        )
        .withColumn(
            "trend",
            F.when(F.col("price_change_pct") > 1.0, "NAIK")
             .when(F.col("price_change_pct") < -1.0, "TURUN")
             .when(F.col("price_change_pct").isNotNull(), "STABIL")
             .otherwise(None)
        )
        .filter(F.col("trend").isNotNull())
    )

    # Ringkasan tren per simbol
    trend_summary = (
        trend
        .groupBy("symbol", "trend")
        .agg(
            F.count("*").alias("n_kejadian"),
            F.round(F.avg("price_change_pct"), 4).alias("avg_change_pct"),
        )
        .orderBy("symbol", "trend")
    )
    return trend_summary


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    print("=" * 60)
    print("  Gold Layer Analysis — CryptoWatch")
    print(f"  Waktu mulai: {datetime.now(timezone.utc).isoformat()}")
    print("=" * 60)

    # Validasi Silver sudah ada
    if not os.path.exists(SILVER_API_PATH):
        print(f"[Gold] ERROR: Silver API tidak ditemukan di {SILVER_API_PATH}")
        print("  → Jalankan dulu: python lakehouse/02_silver.py")
        sys.exit(1)

    spark = build_spark()
    os.makedirs(GOLD_DIR, exist_ok=True)

    try:
        # ── Load Silver ───────────────────────────────────────────────────
        print(f"\n[Gold] Membaca Silver API dari: {SILVER_API_PATH}")
        df_api = spark.read.format("delta").load(SILVER_API_PATH)
        n_api = df_api.count()
        print(f"[Gold] Silver API: {n_api} baris")

        df_rss = None
        if os.path.exists(SILVER_RSS_PATH):
            print(f"[Gold] Membaca Silver RSS dari: {SILVER_RSS_PATH}")
            df_rss = spark.read.format("delta").load(SILVER_RSS_PATH)
            n_rss = df_rss.count()
            print(f"[Gold] Silver RSS: {n_rss} baris")
        else:
            print(f"[Gold] Silver RSS tidak ditemukan — tabel cross-source akan dilewati.")

        # ── Gold 1: crypto_stats (REPRO) ──────────────────────────────────
        stats = gold_crypto_stats(df_api)
        write_gold(stats, "crypto_stats")

        # ── Gold 2: crypto_hourly_volatility (REPRO) ─────────────────────
        vol = gold_hourly_volatility(df_api)
        if vol.count() > 0:
            write_gold(vol, "crypto_hourly_volatility")
        else:
            print("[Gold] Tidak cukup data untuk hourly_volatility (butuh ≥2 observasi per simbol).")

        # ── Gold 3: crypto_spike_alerts (ENHANCED) ────────────────────────
        spikes = gold_spike_alerts(df_api)
        write_gold(spikes, "crypto_spike_alerts")

        # ── Gold 4: crypto_news_price_join (ENHANCED + Bonus cross-source) ─
        if df_rss is not None:
            news_join = gold_news_price_join(spark, spikes, df_rss)
            write_gold(news_join, "crypto_news_price_join")
        else:
            print("[Gold] Melewati crypto_news_price_join — Silver RSS tidak ada.")

        # ── Gold 5: crypto_price_trend (ENHANCED: Window lag) ─────────────
        trend = gold_price_trend(df_api)
        if trend.count() > 0:
            write_gold(trend, "crypto_price_trend")

        # ── Upload semua Gold ke HDFS ─────────────────────────────────────
        print("\n[Gold] Mengupload semua tabel Gold ke HDFS...")
        gold_tables_hdfs = [
            "crypto_stats", "crypto_hourly_volatility",
            "crypto_spike_alerts", "crypto_news_price_join", "crypto_price_trend"
        ]
        for tbl in gold_tables_hdfs:
            local = os.path.join(GOLD_DIR, tbl)
            if os.path.exists(local):
                upload_delta_to_hdfs(local, f"{HDFS_GOLD_DIR}/{tbl}", f"Gold/{tbl}")

        # ── Summary ───────────────────────────────────────────────────────
        print("\n" + "=" * 60)
        print("  SUMMARY Gold Layer")
        print("=" * 60)
        gold_tables = [
            ("crypto_stats",              "REPRO",    "Statistik avg/min/max/stddev per simbol"),
            ("crypto_hourly_volatility",  "REPRO",    "AVG(ABS(change_24h)) per jam (repro ETS)"),
            ("crypto_spike_alerts",       "ENHANCED", "Anomali harga: |z-score| > 2"),
            ("crypto_news_price_join",    "ENHANCED", "Cross-source: spike + volume berita"),
            ("crypto_price_trend",        "ENHANCED", "Tren NAIK/TURUN/STABIL per simbol"),
        ]
        for name, ttype, desc in gold_tables:
            path = os.path.join(GOLD_DIR, name)
            if os.path.exists(path):
                try:
                    n = spark.read.format("delta").load(path).count()
                    status = f"{n:>5} baris"
                except Exception:
                    status = "  (error baca)"
            else:
                status = "  (tidak dibuat)"
            print(f"  [{ttype:<8}] {name:<35} {status}  — {desc}")

        print("\n[Gold] Perbandingan dengan analisis ETS lama:")
        print("  ETS analisis_1 (stats per coin)  → gold/crypto_stats")
        print("    Perbedaan: ETS pakai JSON mentah (ada duplikat) → avg bisa bias")
        print("    Gold: Silver sudah de-dup → avg/stddev akurat")
        print()
        print("  ETS analisis_2 (volatility by hour) → gold/crypto_hourly_volatility")
        print("    Metode SAMA: AVG(ABS(change_24h)) per jam (reproduksi setia)")
        print("    Gold: input Silver bersih (tanpa duplikat) → agregat lebih akurat")
        print("    Analisis lag() granular dipindah ke ENHANCED gold/crypto_price_trend")
        print()
        print("  ETS analisis_3 (news by hour) → gold/crypto_news_price_join")
        print("    Perbedaan: ETS hanya count artikel per jam, tanpa korelasi ke harga")
        print("    Gold: JOIN spike + berita → bisa jawab 'kapan berita mendahului spike harga?'")

    finally:
        spark.stop()

    print("\n[Gold] Done.")


if __name__ == "__main__":
    main()

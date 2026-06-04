"""
04_update_dashboard.py — Bonus +5: Update Dashboard dari Gold Delta Layer
==========================================================================
Membaca tabel Gold Delta (bukan spark_results.json) dan menghasilkan:
    1. dashboard/data/gold_results.json  — file baru khusus Gold layer
    2. dashboard/data/spark_results.json — overwrite agar dashboard Flask yang
       sudah ada (app.py) langsung menampilkan data dari Gold tanpa modifikasi

Strategi bonus +5 tanpa memodifikasi app.py milik anggota lain:
    app.py membaca spark_results.json di /api/data endpoint.
    Script ini menulis ulang spark_results.json dengan format yang sama
    persis tapi isinya berasal dari Gold Delta layer — bukan dari JSON mentah.
    Dengan demikian dashboard otomatis menampilkan data Gold saat di-refresh.

Script ini memungkinkan dashboard untuk menampilkan data dari Gold layer yang:
    - Sudah clean (tanpa duplikat, tipe data benar)
    - Mengandung insight enhanced (spike alerts, trend)
    - Dihitung dari Silver yang sudah di-validasi

Bonus +5: Dashboard Flask membaca dari Gold (via spark_results.json yang diupdate)
Bonus +3: Cross-source join tersedia di gold/crypto_news_price_join

Cara menjalankan:
    python lakehouse/04_update_dashboard.py

Setelah itu jalankan (atau biarkan yang sudah jalan):
    python dashboard/app.py

# [M Faqih Ridho — 5027241123]: integrasi Gold layer ke dashboard.
"""

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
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
# Konfigurasi
# ---------------------------------------------------------------------------
HDFS_NAMENODE    = "hdfs://namenode:8020"
GOLD_DIR         = "./lakehouse_data/gold"
SILVER_API_PATH  = "./lakehouse_data/silver/crypto_api"

DASHBOARD_DATA_DIR = Path(__file__).parent.parent / "dashboard" / "data"
GOLD_OUTPUT_FILE   = DASHBOARD_DATA_DIR / "gold_results.json"
# Overwrite spark_results.json dengan data Gold agar app.py langsung terbaca
SPARK_RESULTS_FILE = DASHBOARD_DATA_DIR / "spark_results.json"


# ---------------------------------------------------------------------------
# SparkSession
# ---------------------------------------------------------------------------
def build_spark(app_name: str = "Dashboard-Gold-CryptoWatch") -> SparkSession:
    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.defaultFS", HDFS_NAMENODE)
    )
    spark = configure_spark_with_delta_pip(
        builder,
        extra_packages=["io.delta:delta-spark_2.12:3.1.0"]
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------------------------------------------------------------------------
# Helper
# ---------------------------------------------------------------------------
def load_gold_table(spark: SparkSession, name: str, limit: int = 100) -> list[dict]:
    path = os.path.join(GOLD_DIR, name)
    if not os.path.exists(path):
        print(f"[Dashboard] Gold table tidak ada: {name} — dilewati.")
        return []
    try:
        df = spark.read.format("delta").load(path).limit(limit)
        return [row.asDict(recursive=True) for row in df.collect()]
    except Exception as e:
        print(f"[Dashboard] Gagal baca {name}: {e}")
        return []


def save_gold_results(payload: dict) -> None:
    DASHBOARD_DATA_DIR.mkdir(parents=True, exist_ok=True)
    tmp = GOLD_OUTPUT_FILE.with_suffix(".tmp")
    tmp.write_text(
        json.dumps(payload, indent=2, default=str),
        encoding="utf-8"
    )
    tmp.replace(GOLD_OUTPUT_FILE)
    print(f"[Dashboard] ✓ Gold results disimpan ke: {GOLD_OUTPUT_FILE}")


def save_spark_results_from_gold(payload: dict) -> None:
    """
    Tulis ulang spark_results.json dengan format yang kompatibel dengan app.py
    tapi isinya berasal dari Gold Delta layer.

    Format yang diharapkan app.py (dibaca di /api/data → spark_results):
        {
            "generated_at": "...",
            "stats_per_coin": [...],
            "volatility_by_hour": [...],
            "news_by_hour": [...],           ← diisi dari crypto_news_price_join
            "mllib": {...},                  ← diisi dengan ringkasan Gold
            "n_api_events": int,
            "n_rss_events": int,
        }
    """
    DASHBOARD_DATA_DIR.mkdir(parents=True, exist_ok=True)

    # Map Gold tables ke format spark_results yang diharapkan app.py
    spark_compat = {
        "generated_at": payload.get("generated_at"),
        "source": "Gold Delta Lake — dibaca oleh 04_update_dashboard.py",
        # stats_per_coin: Gold crypto_stats sudah punya kolom serupa
        "stats_per_coin": payload.get("crypto_stats", []),
        # volatility_by_hour: Gold crypto_hourly_volatility
        "volatility_by_hour": payload.get("crypto_hourly_volatility", []),
        # news_by_hour: dari crypto_news_price_join (berisi n_news_articles per jam)
        "news_by_hour": [
            {
                "hour_utc": r.get("hour_utc"),
                "n_articles": r.get("n_news_articles", 0),
                "n_sources": r.get("n_distinct_sources", 0),
            }
            for r in payload.get("crypto_news_price_join", [])
            if r.get("hour_utc") is not None
        ],
        # Ringkasan MLlib diganti dengan ringkasan Gold enhanced
        "mllib": {
            "source": "Gold Delta Layer (lakehouse/03_gold.py)",
            "spike_alerts_count": len(payload.get("crypto_spike_alerts", [])),
            "trend_summary": payload.get("crypto_price_trend", []),
            "interpretation": payload.get("interpretation", {}),
        },
        "n_api_events": payload.get("summary", {}).get("n_symbols", 0),
        "n_rss_events": len(payload.get("crypto_news_price_join", [])),
        # Data tambahan Gold yang tidak ada di ETS
        "gold_crypto_spike_alerts": payload.get("crypto_spike_alerts", []),
        "gold_crypto_price_trend": payload.get("crypto_price_trend", []),
        "gold_crypto_news_price_join": payload.get("crypto_news_price_join", []),
    }

    tmp = SPARK_RESULTS_FILE.with_suffix(".tmp")
    tmp.write_text(
        json.dumps(spark_compat, indent=2, default=str),
        encoding="utf-8"
    )
    tmp.replace(SPARK_RESULTS_FILE)
    print(f"[Dashboard] ✓ spark_results.json diupdate dari Gold Delta: {SPARK_RESULTS_FILE}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    print("=" * 60)
    print("  Update Dashboard dari Gold Delta Layer — CryptoWatch")
    print(f"  Waktu: {datetime.now(timezone.utc).isoformat()}")
    print("=" * 60)

    if not os.path.exists(GOLD_DIR):
        print(f"[Dashboard] ERROR: Gold dir tidak ada di {GOLD_DIR}")
        print("  → Jalankan dulu: python lakehouse/03_gold.py")
        sys.exit(1)

    spark = build_spark()

    try:
        # Load semua Gold tables
        stats        = load_gold_table(spark, "crypto_stats")
        volatility   = load_gold_table(spark, "crypto_hourly_volatility")
        spikes       = load_gold_table(spark, "crypto_spike_alerts")
        news_join    = load_gold_table(spark, "crypto_news_price_join")
        trend        = load_gold_table(spark, "crypto_price_trend")

        # Hitung jumlah record per tabel
        n_stats      = len(stats)
        n_spikes     = len(spikes)
        n_trend      = len(trend)

        payload = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "source": "Gold Delta Lake (lakehouse/)",
            "note": (
                "Data ini dibaca dari Gold Delta layer — sudah bersih (Silver), "
                "mengandung insight enhanced (spike_alerts, trend, cross-source join)."
            ),
            # Tabel REPRO (reproduksi analisis ETS)
            "crypto_stats": stats,
            "crypto_hourly_volatility": volatility,
            # Tabel ENHANCED
            "crypto_spike_alerts": spikes,
            "crypto_news_price_join": news_join,
            "crypto_price_trend": trend,
            # Summary untuk rendering di dashboard
            "summary": {
                "n_symbols": n_stats,
                "n_spike_events": n_spikes,
                "n_trend_records": n_trend,
            },
            "interpretation": {
                "crypto_stats": (
                    "Statistik harga per koin dari Silver yang sudah bersih. "
                    "Lebih akurat dari ETS karena duplikat sudah dihapus."
                ),
                "crypto_hourly_volatility": (
                    "Volatilitas dihitung menggunakan lag() Window Function — "
                    "perubahan antar observasi aktual, bukan change_24h kumulatif."
                ),
                "crypto_spike_alerts": (
                    "Kejadian anomali harga: baris dengan |z-score| > 2 dari rata-rata "
                    "per simbol. Tidak bisa dihitung di ETS (data belum bersih)."
                ),
                "crypto_news_price_join": (
                    "Cross-source join: volume berita per jam saat spike harga terjadi. "
                    "Menjawab: apakah berita mendahului lonjakan harga kripto?"
                ),
                "crypto_price_trend": (
                    "Tren NAIK/TURUN/STABIL per simbol menggunakan lag() — "
                    "analisis temporal yang tidak bisa dilakukan di pipeline ETS lama."
                ),
            }
        }

        save_gold_results(payload)

        # Tulis juga ke spark_results.json dalam format kompatibel app.py
        # Ini yang membuat bonus +5 bekerja TANPA modifikasi app.py milik anggota lain
        save_spark_results_from_gold(payload)

        print("\n[Dashboard] Preview data yang akan ditampilkan:")
        print(f"  crypto_stats          : {len(stats)} simbol")
        print(f"  crypto_hourly_volatility: {len(volatility)} jam")
        print(f"  crypto_spike_alerts   : {len(spikes)} kejadian anomali")
        print(f"  crypto_news_price_join: {len(news_join)} baris")
        print(f"  crypto_price_trend    : {len(trend)} baris")

        print(f"\n[Dashboard] ✓ Bonus +5 aktif: spark_results.json sekarang berisi data dari Gold Delta")
        print(f"             Dashboard Flask (app.py) akan menampilkan data Gold tanpa perlu dimodifikasi")
        print(f"\n[Dashboard] Buka http://localhost:5000 setelah menjalankan:")
        print("  python dashboard/app.py")

    finally:
        spark.stop()

    print("\n[Dashboard] Done.")


if __name__ == "__main__":
    main()

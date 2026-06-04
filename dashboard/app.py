"""
Flask Dashboard — CryptoWatch
Serving layer yang menggabungkan hasil Spark (historis) + event live dari Kafka consumer.

# [Erlinda Annisa Zahra — 5027241108]: file ini + templates/index.html + static/{style.css,app.js}.

Berjalan di http://localhost:5000
Endpoint:
    GET /             -> HTML dashboard
    GET /api/data     -> JSON gabungan untuk frontend (fetched tiap 30 detik)
"""

import json
import logging
from email.utils import parsedate_to_datetime
from pathlib import Path

from flask import Flask, jsonify, render_template
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
import os

DATA_DIR = Path(__file__).parent / "data"
SPARK_RESULTS = DATA_DIR / "spark_results.json"
LIVE_API = DATA_DIR / "live_api.json"
LIVE_RSS = DATA_DIR / "live_rss.json"

app = Flask(__name__, template_folder="templates", static_folder="static")
app.config["JSON_SORT_KEYS"] = False

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [dashboard] %(levelname)s - %(message)s")
log = logging.getLogger(__name__)

# Inisialisasi SparkSession dengan Delta Lake untuk membaca tabel Gold secara langsung (+5 bonus)
spark = None
try:
    builder = SparkSession.builder.appName("Dashboard-Delta-Reader") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.driver.bindAddress", "127.0.0.1")
    spark = configure_spark_with_delta_pip(builder, extra_packages=["io.delta:delta-spark_2.12:3.1.0"]).getOrCreate()
    log.info("Spark Session untuk membaca Delta Table berhasil dibuat.")
except Exception as e:
    log.error("Gagal menginisialisasi Spark Session di dashboard: %s", e)

def load_json(path: Path, default):
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as e:
        log.warning("File %s rusak: %s", path, e)
        return default


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/data")
def api_data():
    # Ambil data dari static json sebagai fallback/base
    spark_results = load_json(SPARK_RESULTS, default={})
    
    # Baca langsung dari Gold Delta Tables (+5 bonus)
    gold_dir = Path(__file__).parent.parent / "lakehouse_data" / "gold"
    stats_path = gold_dir / "crypto_stats"
    vol_path = gold_dir / "crypto_hourly_volatility"
    
    if spark and stats_path.exists() and vol_path.exists():
        try:
            # 1. Baca crypto_stats
            df_stats = spark.read.format("delta").load(str(stats_path))
            stats_rows = [r.asDict() for r in df_stats.collect()]
            stats_mapped = []
            for r in stats_rows:
                stats_mapped.append({
                    "symbol": r.get("symbol"),
                    "n": None,
                    "avg_usd": r.get("avg_price"),
                    "max_usd": r.get("max_price"),
                    "min_usd": r.get("min_price"),
                    "stddev_usd": r.get("std_price"),
                    "avg_change_pct": 0.0
                })
            
            # 2. Baca crypto_hourly_volatility
            df_vol = spark.read.format("delta").load(str(vol_path))
            vol_rows = [r.asDict() for r in df_vol.collect()]
            vol_mapped = []
            for r in vol_rows:
                vol_mapped.append({
                    "hour_utc": r.get("hour"),
                    "avg_abs_change_pct": (r.get("avg_abs_change") or 0.0) * 100
                })
                
            spark_results["stats_per_coin"] = stats_mapped
            spark_results["volatility_by_hour"] = vol_mapped
            log.info("Dashboard berhasil membaca data langsung dari tabel Gold Delta.")
        except Exception as e:
            log.warning("Gagal membaca Delta table langsung: %s. Menggunakan fallback json.", e)

    live_api = load_json(LIVE_API, default=[])
    live_rss = load_json(LIVE_RSS, default=[])

    # Ambil harga terbaru per simbol dari buffer live API
    latest_by_symbol: dict[str, dict] = {}
    for ev in live_api:
        sym = ev.get("symbol")
        if not sym:
            continue
        prev = latest_by_symbol.get(sym)
        if prev is None or ev.get("timestamp", "") > prev.get("timestamp", ""):
            latest_by_symbol[sym] = ev

    # Dedup per URL, simpan yang paling baru berdasarkan timestamp Kafka
    seen_links: dict[str, dict] = {}
    for a in live_rss:
        link = a.get("link") or a.get("url") or ""
        if not link:
            continue
        prev = seen_links.get(link)
        if prev is None or a.get("timestamp", "") > prev.get("timestamp", ""):
            seen_links[link] = a

    def _pub_sort_key(article: dict) -> str:
        # Urutkan berdasarkan tanggal publikasi asli (field 'published' dari RSS).
        # Format RSS biasanya RFC 2822, misal "Sun, 25 May 2026 10:00:00 +0000".
        pub = article.get("published", "")
        if pub:
            try:
                return parsedate_to_datetime(pub).isoformat()
            except Exception:
                # Jika gagal parse, coba langsung pakai string-nya
                return pub
        # Fallback ke timestamp Kafka (ISO string, sortable secara leksikografis)
        return article.get("timestamp", "")

    top_news = sorted(seen_links.values(), key=_pub_sort_key, reverse=True)[:10]

    return jsonify({
        "spark": spark_results,
        "latest_prices": list(latest_by_symbol.values()),
        "live_api_count": len(live_api),
        "live_rss_count": len(live_rss),
        "top_news": top_news,
        "has_data": {
            "spark": bool(spark_results),
            "live_api": bool(live_api),
            "live_rss": bool(live_rss),
        }
    })


@app.route("/health")
def health():
    return {"status": "ok"}


if __name__ == "__main__":
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    log.info("Dashboard siap di http://localhost:5000")
    app.run(host="0.0.0.0", port=5000, debug=False)

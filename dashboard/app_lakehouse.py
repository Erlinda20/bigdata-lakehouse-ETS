"""
Flask Dashboard — CryptoWatch (LAKEHOUSE VERSION)
Melayani dashboard dengan membaca data SECARA LANGSUNG dari tabel Gold Delta,
memenuhi kriteria Bonus +5 tanpa memodifikasi app.py milik anggota lain.

# [M Faqih Ridho — 5027241123]: implementasi pembacaan Delta langsung dari Flask.

Berjalan di http://localhost:5001
Endpoint:
    GET /             -> HTML dashboard
    GET /api/data     -> JSON gabungan untuk frontend
"""

import json
import logging
import os
import sys
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

from flask import Flask, jsonify, render_template
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


# Bootstrap lingkungan Windows: hadoop.dll di PATH + stdout UTF-8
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


DATA_DIR = Path(__file__).parent / "data"
LIVE_API = DATA_DIR / "live_api.json"
LIVE_RSS = DATA_DIR / "live_rss.json"

# Path ke Gold Delta tables
GOLD_DIR = Path(__file__).parent.parent / "lakehouse_data" / "gold"

app = Flask(__name__, template_folder="templates", static_folder="static")
app.config["JSON_SORT_KEYS"] = False

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [dashboard-lakehouse] %(levelname)s - %(message)s")
log = logging.getLogger(__name__)

# Initialize Spark Session sekali saja saat aplikasi mulai (untuk membaca Delta)
log.info("Menginisialisasi SparkSession untuk membaca tabel Gold Delta...")
builder = (
    SparkSession.builder
    .appName("Dashboard-Lakehouse-CryptoWatch")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(
    builder,
    extra_packages=["io.delta:delta-spark_2.12:3.1.0"]
).getOrCreate()
spark.sparkContext.setLogLevel("WARN")
log.info("SparkSession siap.")


def load_json(path: Path, default):
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as e:
        log.warning("File %s rusak: %s", path, e)
        return default


def load_gold_table(name: str, limit: int = 100) -> list[dict]:
    """Membaca data langsung dari tabel Gold Delta."""
    path = str(GOLD_DIR / name)
    if not os.path.exists(path):
        return []
    try:
        df = spark.read.format("delta").load(path).limit(limit)
        return [row.asDict(recursive=True) for row in df.collect()]
    except Exception as e:
        log.warning(f"Gagal baca {name}: {e}")
        return []


def compute_real_regression(volatility_rows: list[dict], news_rows: list[dict]):
    """
    Regresi linear NYATA antara volume berita per jam (x) dan rata-rata
    volatilitas per jam (y), dihitung dari tabel Gold — bukan angka hardcoded.

    y = avg_abs_pct_change (gold/crypto_hourly_volatility)
    x = n_news_articles     (gold/crypto_news_price_join)

    Mengembalikan dict {slope, intercept, r2, rmse, n_points} atau None bila
    data tidak cukup (< 2 jam yang cocok atau x tidak bervariasi).
    """
    import numpy as np

    vol_map = {
        r.get("hour_utc"): r.get("avg_abs_pct_change")
        for r in volatility_rows
        if r.get("hour_utc") is not None and r.get("avg_abs_pct_change") is not None
    }
    news_map = {
        r.get("hour_utc"): r.get("n_news_articles")
        for r in news_rows
        if r.get("hour_utc") is not None and r.get("n_news_articles") is not None
    }

    common = [h for h in vol_map if h in news_map]
    if len(common) < 2:
        return None

    x = np.array([float(news_map[h]) for h in common])
    y = np.array([float(vol_map[h]) for h in common])
    if x.std() == 0:
        return None

    slope, intercept = np.polyfit(x, y, 1)
    pred = slope * x + intercept
    ss_res = float(((y - pred) ** 2).sum())
    ss_tot = float(((y - y.mean()) ** 2).sum())
    r2 = 1 - ss_res / ss_tot if ss_tot > 0 else 0.0
    rmse = float(np.sqrt(((y - pred) ** 2).mean()))

    return {
        "slope_n_articles": round(float(slope), 4),
        "intercept": round(float(intercept), 4),
        "r2": round(float(r2), 4),
        "rmse": round(rmse, 4),
        "n_points": len(common),
    }


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/data")
def api_data():
    # ── MEMBACA DARI GOLD DELTA SECARA LANGSUNG (Bonus +5) ──
    stats_raw = load_gold_table("crypto_stats")
    volatility_raw = load_gold_table("crypto_hourly_volatility")
    news_join = load_gold_table("crypto_news_price_join")
    spikes = load_gold_table("crypto_spike_alerts")
    trend = load_gold_table("crypto_price_trend")

    # Mapping agar kompatibel dengan ekspektasi frontend (app.js)
    stats_mapped = []
    for r in stats_raw:
        stats_mapped.append({
            "symbol": r.get("symbol"),
            "n": r.get("n_records"),
            "avg_usd": r.get("avg_price_usd"),
            "max_usd": r.get("max_price_usd"),
            "min_usd": r.get("min_price_usd"),
            "stddev_usd": r.get("stddev_price_usd"),
            "avg_change_pct": r.get("avg_change_24h_pct")
        })

    vol_mapped = []
    for r in volatility_raw:
        vol_mapped.append({
            "hour_utc": r.get("hour_utc"),
            "avg_abs_change_pct": r.get("avg_abs_pct_change"),
            "stddev_price_usd": r.get("stddev_price_usd"),
            "n_events": r.get("n_observations")
        })

    # news_by_hour: Gold menulis kolom `n_news_articles`/`n_distinct_sources`.
    # Frontend (app.js) membaca `n_articles`, jadi kita map ke key tersebut.
    # Dedup per jam karena cabang spike bisa menghasilkan banyak baris/jam.
    news_by_hour_map: dict = {}
    for r in news_join:
        h = r.get("hour_utc")
        if h is None:
            continue
        news_by_hour_map[h] = {
            "hour_utc": h,
            "n_articles": r.get("n_news_articles", 0),
            "n_sources": r.get("n_distinct_sources", 0),
        }
    news_by_hour = sorted(news_by_hour_map.values(), key=lambda x: x["hour_utc"])

    # MLlib: regresi linear NYATA dari Gold (bukan angka hardcoded).
    real_lr = compute_real_regression(volatility_raw, news_join)
    mllib = {
        "source": "Gold Delta Layer (lakehouse/03_gold.py)",
        "spike_alerts_count": len(spikes),
        "trend_summary": trend,
        "interpretation": {
            "crypto_stats": "Statistik per koin dari Silver yang sudah deduplicated.",
            "crypto_hourly_volatility": "AVG(ABS(change_24h)) per jam — reproduksi ETS di atas Silver bersih.",
            "crypto_spike_alerts": "Deteksi anomali harga (|z-score| > 2).",
            "crypto_news_price_join": "Cross-source join berita & harga per jam.",
            "crypto_price_trend": "Tren NAIK/TURUN/STABIL per koin via lag().",
        },
    }
    # Hanya tampilkan panel regresi bila ada hasil nyata; jika data belum cukup,
    # panel MLlib akan tersembunyi otomatis (app.js cek keberadaan linear_regression).
    if real_lr is not None:
        mllib["linear_regression"] = real_lr

    spark_results = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": "Gold Delta Lake (Direct Read via PySpark)",
        "stats_per_coin": stats_mapped,
        "volatility_by_hour": vol_mapped,
        "news_by_hour": news_by_hour,
        "mllib": mllib,
        "n_api_events": len(stats_mapped),
        "n_rss_events": len(news_join),
        "gold_crypto_spike_alerts": spikes,
        "gold_crypto_price_trend": trend,
        "gold_crypto_news_price_join": news_join,
    }

    # ── LIVE DATA ──
    live_api = load_json(LIVE_API, default=[])
    live_rss = load_json(LIVE_RSS, default=[])

    latest_by_symbol: dict[str, dict] = {}
    for ev in live_api:
        sym = ev.get("symbol")
        if not sym:
            continue
        prev = latest_by_symbol.get(sym)
        if prev is None or ev.get("timestamp", "") > prev.get("timestamp", ""):
            latest_by_symbol[sym] = ev

    seen_links: dict[str, dict] = {}
    for a in live_rss:
        link = a.get("link") or a.get("url") or ""
        if not link:
            continue
        prev = seen_links.get(link)
        if prev is None or a.get("timestamp", "") > prev.get("timestamp", ""):
            seen_links[link] = a

    def _pub_sort_key(article: dict) -> str:
        pub = article.get("published", "")
        if pub:
            try:
                return parsedate_to_datetime(pub).isoformat()
            except Exception:
                return pub
        return article.get("timestamp", "")

    top_news = sorted(seen_links.values(), key=_pub_sort_key, reverse=True)[:10]

    return jsonify({
        "spark": spark_results,
        "latest_prices": list(latest_by_symbol.values()),
        "live_api_count": len(live_api),
        "live_rss_count": len(live_rss),
        "top_news": top_news,
        "has_data": {
            "spark": bool(stats_mapped), # Check if gold stats exist
            "live_api": bool(live_api),
            "live_rss": bool(live_rss),
        }
    })


@app.route("/health")
def health():
    return {"status": "ok"}


if __name__ == "__main__":
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    # Menjalankan di port 5001 agar tidak bentrok dengan app.py asli jika berjalan bersamaan
    log.info("Dashboard Lakehouse (Direct Delta Read) siap di http://localhost:5001")
    app.run(host="0.0.0.0", port=5001, debug=False)

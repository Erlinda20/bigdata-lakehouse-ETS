"""
01_bronze.py — Bronze Layer Ingestion (CryptoWatch)
====================================================
Membaca file JSON mentah dari HDFS (atau lokal sebagai fallback) yang sudah
dikumpulkan oleh consumer ETS, lalu menyimpannya ke format Delta Lake sebagai
Bronze layer (raw, tidak diubah, hanya ditambah metadata ingest).

Sumber data:
    HDFS (default) : hdfs://namenode:8020/data/crypto/api/
                     hdfs://namenode:8020/data/crypto/rss/
    Lokal (fallback): ./sample_data/api/  dan  ./sample_data/rss/

Output Delta tables:
    ./lakehouse_data/bronze/crypto_api   — data harga dari CoinGecko API
    ./lakehouse_data/bronze/crypto_rss   — data berita dari RSS feeds

Cara menjalankan:
    # Dengan HDFS aktif (default):
    python lakehouse/01_bronze.py

    # Dengan data lokal (HDFS tidak aktif):
    python lakehouse/01_bronze.py --use-local

    # Dengan path eksplisit:
    python lakehouse/01_bronze.py --use-local --api-path ./sample_data/api --rss-path ./sample_data/rss

# [M Faqih Ridho — 5027241123]: implementasi Bronze layer.
"""

import argparse
import os
import sys
import json
import shutil
import tempfile
from pathlib import Path
from datetime import datetime, timezone

from hdfs import InsecureClient
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit
from delta import configure_spark_with_delta_pip


# ---------------------------------------------------------------------------
# Bootstrap lingkungan Windows (dipakai semua script lakehouse)
#   1. Pastikan HADOOP_HOME\bin ada di PATH agar JVM bisa load hadoop.dll
#      (tanpa ini: UnsatisfiedLinkError: NativeIO$Windows.access0)
#   2. Paksa stdout/stderr UTF-8 agar karakter ✓/─ tidak memicu
#      UnicodeEncodeError di console cp1252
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
    """
    Upload seluruh isi folder Delta Lake (Parquet + _delta_log) ke HDFS
    menggunakan WebHDFS (port 9870). Folder di HDFS di-overwrite.

    Struktur yang diupload:
        local_path/
        ├── part-*.snappy.parquet
        └── _delta_log/
            ├── 000...json
            └── ...

    Returns True jika berhasil, False jika gagal (error tidak menghentikan program).
    """
    local = Path(local_path)
    if not local.exists():
        print(f"[HDFS] {label}: folder lokal tidak ditemukan — skip upload.")
        return False

    try:
        client = InsecureClient(HDFS_WEBUI, user=HDFS_USER)

        # Hapus folder lama di HDFS lalu buat ulang
        try:
            client.delete(hdfs_path, recursive=True)
        except Exception:
            pass
        client.makedirs(hdfs_path)

        # Upload rekursif semua file (termasuk _delta_log/)
        n_files = 0
        for file in local.rglob("*"):
            if not file.is_file():
                continue
            rel = file.relative_to(local)
            hdfs_file = f"{hdfs_path}/{rel.as_posix()}"
            # Buat parent dir di HDFS jika perlu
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
HDFS_API_PATH   = f"{HDFS_NAMENODE}/data/crypto/api/"
HDFS_RSS_PATH   = f"{HDFS_NAMENODE}/data/crypto/rss/"

HDFS_WEBUI      = "http://localhost:9870"
HDFS_USER       = "root"
HDFS_BRONZE_API = "/data/crypto/bronze/crypto_api"
HDFS_BRONZE_RSS = "/data/crypto/bronze/crypto_rss"

BRONZE_API_PATH = "./lakehouse_data/bronze/crypto_api"
BRONZE_RSS_PATH = "./lakehouse_data/bronze/crypto_rss"

# Minimal dummy data (dipakai jika tidak ada sumber data sama sekali)
DUMMY_API = [
    {"symbol":"BTC","gecko_id":"bitcoin","price_usd":65432.10,"price_idr":1023456789,
     "change_24h":2.35,"last_updated_at":1717000000,"timestamp":"2024-05-29T10:00:00+00:00","source":"coingecko"},
    {"symbol":"ETH","gecko_id":"ethereum","price_usd":3521.55,"price_idr":55123456,
     "change_24h":-1.20,"last_updated_at":1717000000,"timestamp":"2024-05-29T10:00:00+00:00","source":"coingecko"},
    {"symbol":"BNB","gecko_id":"binancecoin","price_usd":590.30,"price_idr":9234567,
     "change_24h":0.80,"last_updated_at":1717000000,"timestamp":"2024-05-29T10:00:00+00:00","source":"coingecko"},
    {"symbol":"BTC","gecko_id":"bitcoin","price_usd":66100.00,"price_idr":1035000000,
     "change_24h":3.10,"last_updated_at":1717003600,"timestamp":"2024-05-29T11:00:00+00:00","source":"coingecko"},
    {"symbol":"ETH","gecko_id":"ethereum","price_usd":3480.00,"price_idr":54500000,
     "change_24h":-2.10,"last_updated_at":1717003600,"timestamp":"2024-05-29T11:00:00+00:00","source":"coingecko"},
    {"symbol":"BNB","gecko_id":"binancecoin","price_usd":595.00,"price_idr":9310000,
     "change_24h":1.60,"last_updated_at":1717003600,"timestamp":"2024-05-29T11:00:00+00:00","source":"coingecko"},
    {"symbol":"BTC","gecko_id":"bitcoin","price_usd":72000.00,"price_idr":1127000000,
     "change_24h":8.50,"last_updated_at":1717007200,"timestamp":"2024-05-29T12:00:00+00:00","source":"coingecko"},
    {"symbol":"ETH","gecko_id":"ethereum","price_usd":3600.00,"price_idr":56350000,
     "change_24h":1.50,"last_updated_at":1717007200,"timestamp":"2024-05-29T12:00:00+00:00","source":"coingecko"},
    {"symbol":"BNB","gecko_id":"binancecoin","price_usd":580.00,"price_idr":9080000,
     "change_24h":-0.50,"last_updated_at":1717007200,"timestamp":"2024-05-29T12:00:00+00:00","source":"coingecko"},
    {"symbol":"BTC","gecko_id":"bitcoin","price_usd":64000.00,"price_idr":1001600000,
     "change_24h":-3.20,"last_updated_at":1717010800,"timestamp":"2024-05-29T13:00:00+00:00","source":"coingecko"},
    {"symbol":"ETH","gecko_id":"ethereum","price_usd":3400.00,"price_idr":53210000,
     "change_24h":-3.50,"last_updated_at":1717010800,"timestamp":"2024-05-29T13:00:00+00:00","source":"coingecko"},
    {"symbol":"BNB","gecko_id":"binancecoin","price_usd":610.00,"price_idr":9548000,
     "change_24h":4.20,"last_updated_at":1717010800,"timestamp":"2024-05-29T13:00:00+00:00","source":"coingecko"},
]

DUMMY_RSS = [
    {"source":"coindesk","title":"Bitcoin Surges Past $66K on ETF Inflows","link":"https://coindesk.com/article1",
     "summary":"BTC rises sharply as ETF products see record inflows.","published":"Wed, 29 May 2024 10:05:00 +0000",
     "author":"CoinDesk","timestamp":"2024-05-29T10:05:00+00:00","url_hash":"abc12345"},
    {"source":"cointelegraph","title":"Ethereum Faces Resistance at $3,500","link":"https://cointelegraph.com/article2",
     "summary":"ETH struggles to break through key resistance level.","published":"Wed, 29 May 2024 10:15:00 +0000",
     "author":"CoinTelegraph","timestamp":"2024-05-29T10:15:00+00:00","url_hash":"def67890"},
    {"source":"decrypt","title":"BNB Chain DeFi Volume Hits Monthly High","link":"https://decrypt.co/article3",
     "summary":"BNB chain sees surge in DeFi activity with record volumes.","published":"Wed, 29 May 2024 11:00:00 +0000",
     "author":"Decrypt","timestamp":"2024-05-29T11:00:00+00:00","url_hash":"ghi11111"},
    {"source":"bitcoinmag","title":"Bitcoin Whale Accumulation Signals Bullish Trend","link":"https://bitcoinmagazine.com/article4",
     "summary":"On-chain data shows large wallet accumulation near $65K support.","published":"Wed, 29 May 2024 11:30:00 +0000",
     "author":"Bitcoin Magazine","timestamp":"2024-05-29T11:30:00+00:00","url_hash":"jkl22222"},
    {"source":"coindesk","title":"Crypto Market Cap Reaches $2.5 Trillion","link":"https://coindesk.com/article5",
     "summary":"Total market capitalisation climbs as altcoins rally alongside BTC.","published":"Wed, 29 May 2024 12:10:00 +0000",
     "author":"CoinDesk","timestamp":"2024-05-29T12:10:00+00:00","url_hash":"mno33333"},
    {"source":"cointelegraph","title":"BTC Spike to $72K Triggers Mass Liquidations","link":"https://cointelegraph.com/article6",
     "summary":"Short positions worth $500M liquidated as Bitcoin surges unexpectedly.","published":"Wed, 29 May 2024 12:05:00 +0000",
     "author":"CoinTelegraph","timestamp":"2024-05-29T12:05:00+00:00","url_hash":"pqr44444"},
    {"source":"decrypt","title":"DeFi Protocols Report Record TVL This Week","link":"https://decrypt.co/article7",
     "summary":"Total value locked across DeFi protocols exceeds $100B threshold.","published":"Wed, 29 May 2024 13:00:00 +0000",
     "author":"Decrypt","timestamp":"2024-05-29T13:00:00+00:00","url_hash":"stu55555"},
]


# ---------------------------------------------------------------------------
# SparkSession dengan Delta Lake
# ---------------------------------------------------------------------------
def build_spark(app_name: str = "Bronze-CryptoWatch") -> SparkSession:
    """Inisialisasi SparkSession dengan Delta Lake extension."""
    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Konfigurasi HDFS namenode
    )
    spark = configure_spark_with_delta_pip(
        builder,
        extra_packages=["io.delta:delta-spark_2.12:3.1.0"]
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------------------------------------------------------------------------
# Helper: siapkan data lokal (dari live_*.json consumer atau dummy)
# ---------------------------------------------------------------------------
def _prepare_local_source(topic: str, custom_path: str | None, tmpdir: Path) -> str | None:
    """
    Urutan prioritas sumber data lokal:
    1. custom_path yang diberikan via argumen CLI
    2. dashboard/data/live_api.json atau live_rss.json (hasil consumer ETS)
    3. Dummy data bawaan
    """
    if custom_path and os.path.exists(custom_path):
        print(f"[Bronze] Menggunakan path lokal eksplisit: {custom_path}")
        # .as_uri() menghasilkan URI yang valid lintas-OS (Windows: file:///C:/...)
        return Path(custom_path).absolute().as_uri()

    # Coba ambil dari live copy consumer
    live_file_map = {
        "api": Path(__file__).parent.parent / "dashboard" / "data" / "live_api.json",
        "rss": Path(__file__).parent.parent / "dashboard" / "data" / "live_rss.json",
    }
    live_file = live_file_map.get(topic)
    if live_file and live_file.exists():
        try:
            records = json.loads(live_file.read_text(encoding="utf-8"))
            if isinstance(records, list) and len(records) > 0:
                # Tulis sebagai array JSON tunggal (format yang dikenal multiLine)
                out_dir = tmpdir / topic
                out_dir.mkdir(parents=True, exist_ok=True)
                out_file = out_dir / "live.json"
                out_file.write_text(
                    json.dumps(records, ensure_ascii=False, indent=2),
                    encoding="utf-8"
                )
                print(f"[Bronze] Menggunakan live copy consumer: {live_file} ({len(records)} records)")
                return out_dir.absolute().as_uri()
        except Exception as e:
            print(f"[Bronze] Gagal baca live file {live_file}: {e}")

    # Fallback: dummy data
    dummy_map = {"api": DUMMY_API, "rss": DUMMY_RSS}
    dummy = dummy_map.get(topic, [])
    out_dir = tmpdir / topic
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / "dummy.json"
    out_file.write_text(json.dumps(dummy, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[Bronze] HDFS tidak tersedia — menggunakan dummy data ({len(dummy)} records) untuk topic={topic}")
    return out_dir.absolute().as_uri()


# ---------------------------------------------------------------------------
# Ingest satu sumber ke Bronze Delta
# ---------------------------------------------------------------------------
def ingest_to_bronze(
    spark: SparkSession,
    source_path: str,
    dest_path: str,
    source_label: str,
) -> int:
    """
    Baca JSON dari source_path, tambahkan kolom metadata, simpan ke Delta.

    Metadata yang ditambahkan:
        _ingested_at  : timestamp saat proses ingest berjalan
        _source       : label sumber data ("api" atau "rss")
    """
    print(f"\n[Bronze] Ingest {source_label} dari: {source_path}")
    df = (
        spark.read
        .option("multiLine", "true")
        .option("mode", "PERMISSIVE")
        .json(source_path)
    )

    # Tambahkan kolom metadata wajib sesuai spesifikasi tugas
    df = (
        df
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source", lit(source_label))
    )

    count = df.count()
    print(f"[Bronze] {count} baris akan ditulis ke: {dest_path}")

    # mode="append" agar bisa re-ingest tanpa hapus data lama
    os.makedirs(os.path.dirname(dest_path) if os.path.dirname(dest_path) else ".", exist_ok=True)
    (
        df.write
        .format("delta")
        .mode("append")
        .save(dest_path)
    )

    print(f"[Bronze] ✓ Berhasil tulis {count} baris ke Bronze ({source_label})")
    return count


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def parse_args():
    p = argparse.ArgumentParser(
        description="Bronze layer ingestion: HDFS JSON -> Delta Lake"
    )
    p.add_argument(
        "--use-local", action="store_true",
        help="Gunakan data lokal/dummy (jika HDFS tidak aktif)"
    )
    p.add_argument(
        "--api-path", default=None,
        help="Path lokal ke direktori JSON API (opsional, hanya saat --use-local)"
    )
    p.add_argument(
        "--rss-path", default=None,
        help="Path lokal ke direktori JSON RSS (opsional, hanya saat --use-local)"
    )
    return p.parse_args()


def main():
    args = parse_args()
    tmpdir = Path(tempfile.mkdtemp(prefix="bronze_staging_"))

    print("=" * 60)
    print("  Bronze Layer Ingestion — CryptoWatch")
    print(f"  Waktu mulai: {datetime.now(timezone.utc).isoformat()}")
    print("=" * 60)

    spark = build_spark()

    try:
        # ── Tentukan sumber data ─────────────────────────────────────────
        use_local = args.use_local

        if not use_local:
            # Coba HDFS — jika gagal, fallback ke lokal
            try:
                spark.read.option("multiLine", "true").json(HDFS_API_PATH).count()
                api_src = HDFS_API_PATH
                rss_src = HDFS_RSS_PATH
                print(f"[Bronze] HDFS tersedia — membaca dari {HDFS_API_PATH}")
            except Exception as e:
                print(f"[Bronze] HDFS tidak dapat diakses ({e}) — fallback ke lokal")
                use_local = True

        if use_local:
            api_src = _prepare_local_source("api", args.api_path, tmpdir)
            rss_src = _prepare_local_source("rss", args.rss_path, tmpdir)

        # ── Ingest ke Bronze (lokal) ─────────────────────────────────────
        n_api = ingest_to_bronze(spark, api_src, BRONZE_API_PATH, "api")
        n_rss = ingest_to_bronze(spark, rss_src, BRONZE_RSS_PATH, "rss")

        # ── Upload Bronze ke HDFS ────────────────────────────────────────
        print("\n[Bronze] Mengupload Delta Lake ke HDFS...")
        upload_delta_to_hdfs(BRONZE_API_PATH, HDFS_BRONZE_API, "Bronze API")
        upload_delta_to_hdfs(BRONZE_RSS_PATH, HDFS_BRONZE_RSS, "Bronze RSS")

        # ── Summary ──────────────────────────────────────────────────────
        print("\n" + "=" * 60)
        print("  SUMMARY Bronze Layer")
        print("=" * 60)
        print(f"  API  (crypto_api) : {n_api:>6} baris")
        print(f"  RSS  (crypto_rss) : {n_rss:>6} baris")
        print(f"  Total             : {n_api + n_rss:>6} baris")
        print(f"\n  Output Lokal : {BRONZE_API_PATH}")
        print(f"               : {BRONZE_RSS_PATH}")
        print(f"  Output HDFS  : {HDFS_BRONZE_API}")
        print(f"               : {HDFS_BRONZE_RSS}")
        print()

        # Preview schema Bronze API
        print("[Bronze] Schema Bronze API:")
        spark.read.format("delta").load(BRONZE_API_PATH).printSchema()

        print("[Bronze] Preview 5 baris Bronze API:")
        spark.read.format("delta").load(BRONZE_API_PATH).show(5, truncate=True)

        if n_api == 0 and n_rss == 0:
            print("[Bronze] WARNING: Tidak ada data yang berhasil diingest.")
            print("  → Jalankan producer_api.py dan consumer_to_hdfs.py dulu,")
            print("    atau gunakan --use-local untuk data dummy.")
            sys.exit(1)

    finally:
        spark.stop()
        shutil.rmtree(tmpdir, ignore_errors=True)


if __name__ == "__main__":
    main()

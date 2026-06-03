# Lakehouse (CryptoWatch) — Delta Lake upgrade

This folder implements the Data Lakehouse upgrade for the CryptoWatch topic.

Structure added:

```
lakehouse/
  README_lakehouse.md
  00_setup.md
  01_bronze.py
  02_silver.py
  03_gold.py
```

Quick usage:

- Install dependencies: `pip install -r requirements.txt`
- Run Bronze ingest (reads HDFS or local JSON):
  `python lakehouse/01_bronze.py --use-local ./sample_json/crypto_api ./sample_json/crypto_rss`
- Run Silver cleaning + Time Travel demo:
  `python lakehouse/02_silver.py`
- Run Gold analyses:
  `python lakehouse/03_gold.py`

See `00_setup.md` for Spark/Delta notes and the scripts for implementation details.

Topic: CryptoWatch — produces Bronze, Silver, Gold Delta tables under `./lakehouse_data/`.

# check_gold.py
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
import os

builder = SparkSession.builder.appName("Check-Gold") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

gold_dir = "./lakehouse_data/gold"
tables = [
    ("crypto_stats", os.path.join(gold_dir, "crypto_stats")),
    ("crypto_hourly_volatility", os.path.join(gold_dir, "crypto_hourly_volatility")),
    ("crypto_spike_alerts", os.path.join(gold_dir, "crypto_spike_alerts")),
    ("crypto_news_price_join", os.path.join(gold_dir, "crypto_news_price_join")),
]

for name, path in tables:
    print(f"\n==================================================================")
    print(f" TABLE: {name} (Path: {path})")
    print(f"==================================================================")
    if os.path.exists(path):
        try:
            df = spark.read.format("delta").load(path)
            df.show(10, truncate=False)
        except Exception as e:
            print(f"Error loading {name}: {e}")
    else:
        print(f"Table path does not exist.")

spark.stop()

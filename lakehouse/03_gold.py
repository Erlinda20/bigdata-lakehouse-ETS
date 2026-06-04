from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import avg, min as spark_min, max as spark_max, stddev, col, abs as spark_abs, lag, hour, to_timestamp
from pyspark.sql import Window
import os


def build_spark(app_name="Gold-Crypto"):
    builder = SparkSession.builder.appName(app_name) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

    spark = configure_spark_with_delta_pip(builder, extra_packages=["io.delta:delta-spark_2.12:3.1.0"]) \
        .getOrCreate()
    return spark


def main():
    spark = build_spark()
    silver_all = "./lakehouse_data/silver/crypto_all"
    gold_dir = "./lakehouse_data/gold"
    os.makedirs(gold_dir, exist_ok=True)

    if not os.path.exists(silver_all):
        print(f"Silver data not found at {silver_all}. Run 02_silver.py first.")
        return

    df = spark.read.format("delta").load(silver_all)

    # Gold 1: crypto_stats (reproduce) - avg/min/max/stddev per symbol
    if "symbol" in df.columns and "price_usd" in df.columns:
        stats = df.groupBy("symbol").agg(
            avg("price_usd").alias("avg_price"),
            spark_min("price_usd").alias("min_price"),
            spark_max("price_usd").alias("max_price"),
            stddev("price_usd").alias("std_price")
        )
        stats.write.format("delta").mode("overwrite").save(os.path.join(gold_dir, "crypto_stats"))
        print("Wrote gold/crypto_stats")
    else:
        print("Columns symbol/price_usd not found — skipping crypto_stats.")

    # Gold 2: crypto_hourly_volatility (reproduce) - avg absolute change per hour
    if "symbol" in df.columns and "price_usd" in df.columns and "timestamp" in df.columns:
        window = Window.partitionBy("symbol").orderBy("timestamp")
        df2 = df.withColumn("prev_price", lag("price_usd", 1).over(window))
        df2 = df2.withColumn("timestamp_ts", to_timestamp("timestamp")) \
            .withColumn("hour", hour("timestamp_ts"))
        df2 = df2.withColumn("pct_change", (col("price_usd") - col("prev_price")) / col("prev_price"))
        vol = df2.groupBy("hour").agg(avg(spark_abs(col("pct_change"))).alias("avg_abs_change"))
        vol.write.format("delta").mode("overwrite").save(os.path.join(gold_dir, "crypto_hourly_volatility"))
        print("Wrote gold/crypto_hourly_volatility")
    else:
        print("Skipping hourly volatility — required columns missing.")

    # Gold Enhanced: crypto_spike_alerts (anomaly detection using z-score)
    if "symbol" in df.columns and "price_usd" in df.columns:
        baseline = df.groupBy("symbol").agg(avg("price_usd").alias("mean_price"), stddev("price_usd").alias("std_price"))
        spikes = df.join(baseline, on="symbol", how="inner") \
            .withColumn("z_score", (col("price_usd") - col("mean_price")) / col("std_price")) \
            .filter(spark_abs(col("z_score")) > 2) \
            .select("symbol", "price_usd", "timestamp", "z_score", "mean_price")

        spikes.write.format("delta").mode("overwrite").save(os.path.join(gold_dir, "crypto_spike_alerts"))
        print(f"Wrote gold/crypto_spike_alerts, rows={spikes.count()}")
    else:
        print("Skipping spike detection — required columns missing.")

    # Optional: try cross-source join with news if columns exist (title/timestamp)
    news_join_path = os.path.join("./lakehouse_data/silver/", "crypto_rss")
    try:
        if os.path.exists(news_join_path):
            news = spark.read.format("delta").load(news_join_path)
            if set(["timestamp"]).issubset(df.columns) and set(["timestamp"]).issubset(news.columns):
                # time-window join: news within +/- 1 hour of price spike
                # AND news text mentions the coin symbol (lower case check)
                spikes = spark.read.format("delta").load(os.path.join(gold_dir, "crypto_spike_alerts"))
                if "timestamp" in spikes.columns:
                    from pyspark.sql import functions as F
                    
                    # We only attempt conditional join if spikes table has data
                    if spikes.count() > 0:
                        join_cond = (
                            (F.abs(F.col("spikes.timestamp").cast("long") - F.col("news.timestamp").cast("long")) <= 3600) &
                            (
                                F.lower(F.col("news.title")).contains(F.lower(F.col("spikes.symbol"))) |
                                F.lower(F.col("news.summary")).contains(F.lower(F.col("spikes.symbol")))
                            )
                        )
                        joined = spikes.alias("spikes").join(news.alias("news"), join_cond, how="inner") \
                            .select(
                                F.col("spikes.symbol"),
                                F.col("spikes.price_usd"),
                                F.col("spikes.timestamp").alias("spike_time"),
                                F.col("news.title").alias("news_title"),
                                F.col("news.timestamp").alias("news_time")
                            )
                    else:
                        # Fallback schema if no price spikes exist
                        joined = (spikes
                                  .withColumn("spike_time", col("timestamp"))
                                  .withColumn("news_title", F.lit(None).cast("string"))
                                  .withColumn("news_time", F.lit(None).cast("string"))
                                  .select("symbol", "price_usd", "spike_time", "news_title", "news_time"))
                    
                    joined.write.format("delta").mode("overwrite").save(os.path.join(gold_dir, "crypto_news_price_join"))
                    print(f"Wrote gold/crypto_news_price_join, rows={joined.count()}")
    except Exception as e:
        print("Skipping cross-source join: ", e)

    spark.stop()


if __name__ == "__main__":
    main()

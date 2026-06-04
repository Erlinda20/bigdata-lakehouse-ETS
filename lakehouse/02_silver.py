from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import col, to_timestamp, hour, lit
from delta.tables import DeltaTable
import os


def build_spark(app_name="Silver-Crypto"):
    builder = SparkSession.builder.appName(app_name) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

    spark = configure_spark_with_delta_pip(builder, extra_packages=["io.delta:delta-spark_2.12:3.1.0"])\
        .getOrCreate()
    return spark


def clean_crypto(bronze_path, silver_path, spark):
    df = spark.read.format("delta").load(bronze_path)

    # Transformations (>=3): drop duplicates, cast timestamp, handle null/invalid prices
    # 1) drop duplicates by (symbol, timestamp) if available
    key_cols = [c for c in ["symbol", "timestamp"] if c in df.columns]
    if key_cols:
        df = df.dropDuplicates(key_cols)

    # 2) cast timestamp
    if "timestamp" in df.columns:
        df = df.withColumn("timestamp", to_timestamp(col("timestamp")))
        df = df.withColumn("hour", hour(col("timestamp")))

    # 3) filter invalid prices (price_usd > 0) when column exists
    if "price_usd" in df.columns:
        df = df.filter((col("price_usd").isNotNull()) & (col("price_usd") > 0))

    # Ensure target dir
    os.makedirs(silver_path, exist_ok=True)
    df.write.format("delta").mode("overwrite").save(silver_path)
    print(f"Wrote cleaned Silver -> {silver_path}, rows={df.count()}")
    return df


def demo_time_travel(silver_path, spark):
    print("=== Time Travel demo ===")
    deltaTable = DeltaTable.forPath(spark, silver_path)
    print("=== History ===")
    deltaTable.history().select("version", "timestamp", "operation").show(truncate=False)

    # Update: set null price_usd to 0 (if column exists)
    if "price_usd" in [c.lower() for c in spark.read.format("delta").load(silver_path).columns]:
        print("Applying sample update: null price_usd -> 0")
        # Use canonical column name check
        df_now = spark.read.format("delta").load(silver_path)
        if "price_usd" in df_now.columns:
            deltaTable.update(
                condition="price_usd IS NULL",
                set={"price_usd": "0"}
            )

            print("=== Current distinct price_usd values ===")
            spark.read.format("delta").load(silver_path).groupBy("price_usd").count().show()

            print("=== Version 0 (original) distinct price_usd values ===")
            spark.read.format("delta").option("versionAsOf", 0).load(silver_path).groupBy("price_usd").count().show()
    else:
        print("No price_usd column found — skipping update demo.")


def main():
    spark = build_spark()
    bronze_api = "./lakehouse_data/bronze/crypto/crypto_api"
    bronze_rss = "./lakehouse_data/bronze/crypto/crypto_rss"

    silver_api = "./lakehouse_data/silver/crypto_api"
    silver_rss = "./lakehouse_data/silver/crypto_rss"
    silver_all = "./lakehouse_data/silver/crypto_all"

    # Clean each source if exists
    if os.path.exists(bronze_api):
        df_api = clean_crypto(bronze_api, silver_api, spark)
    else:
        print(f"Bronze API path not found: {bronze_api}")

    if os.path.exists(bronze_rss):
        df_rss = clean_crypto(bronze_rss, silver_rss, spark)
    else:
        print(f"Bronze RSS path not found: {bronze_rss}")

    # Combine sources into one silver table (union)
    parts = []
    if os.path.exists(silver_api):
        parts.append(spark.read.format("delta").load(silver_api))
    if os.path.exists(silver_rss):
        parts.append(spark.read.format("delta").load(silver_rss))

    if parts:
        combined = parts[0]
        for p in parts[1:]:
            combined = combined.unionByName(p, allowMissingColumns=True)

        os.makedirs(os.path.dirname(silver_all), exist_ok=True)
        combined.write.format("delta").mode("overwrite").save(silver_all)
        print(f"Wrote combined Silver -> {silver_all}, rows={combined.count()}")

        # Time Travel demo
        demo_time_travel(silver_all, spark)

        # Demo Schema Evolution (+2 bonus)
        print("\n=== Demo Schema Evolution ===")
        evolved_df = combined.limit(1).withColumn("schema_notes", lit("demo schema evolution"))
        evolved_df.write.format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .save(silver_all)
        print("Schema Evolution sukses! Membaca skema baru:")
        spark.read.format("delta").load(silver_all).printSchema()
    else:
        print("No silver parts to combine.")

    spark.stop()


if __name__ == "__main__":
    main()

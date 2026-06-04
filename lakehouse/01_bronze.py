import argparse
import os
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import current_timestamp, lit


def build_spark(use_local=False, app_name="Bronze-Crypto"):
    builder = SparkSession.builder.appName(app_name) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    
    if not use_local:
        builder = builder.config("spark.hadoop.fs.defaultFS", "hdfs://localhost:9000")

    spark = configure_spark_with_delta_pip(builder, extra_packages=["io.delta:delta-spark_2.12:3.1.0"])\
        .getOrCreate()
    return spark


def ingest(source_path, dest_path, source_label, spark):
    if source_path.startswith("hdfs://") or os.path.exists(source_path):
        df = spark.read.option("multiLine", True).json(source_path)
    else:
        print(f"Source not found: {source_path}")
        return 0

    df = df.withColumn("_ingested_at", current_timestamp()).withColumn("_source", lit(source_label))
    df.write.format("delta").mode("append").save(dest_path)
    cnt = df.count()
    print(f"Ingested {cnt} rows from {source_label} -> {dest_path}")
    return cnt


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("paths", nargs="*", help="If provided, local paths: api_path rss_path")
    parser.add_argument("--use-local", action="store_true", help="Use local JSON directories instead of HDFS")
    args = parser.parse_args()

    spark = build_spark(use_local=args.use_local)

    # Defaults (HDFS)
    api_src = "hdfs://localhost:9000/data/crypto/api/"
    rss_src = "hdfs://localhost:9000/data/crypto/rss/"

    if args.use_local and len(args.paths) >= 2:
        api_src, rss_src = args.paths[0], args.paths[1]

    bronze_dir = os.path.abspath(os.path.join("./lakehouse_data/bronze/", "crypto"))
    os.makedirs(bronze_dir, exist_ok=True)

    dest_api = "file://" + os.path.join(bronze_dir, "crypto_api").replace("\\", "/")
    dest_rss = "file://" + os.path.join(bronze_dir, "crypto_rss").replace("\\", "/")

    ingest(api_src, dest_api, "api", spark)
    ingest(rss_src, dest_rss, "rss", spark)

    spark.stop()


if __name__ == "__main__":
    main()

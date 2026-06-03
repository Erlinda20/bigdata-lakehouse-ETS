# Setup — Spark + Delta

1. Install Python dependencies (from repo root):

```bash
pip install -r requirements.txt
```

2. The scripts use `delta-spark` to configure SparkSession via `configure_spark_with_delta_pip`.

3. The scripts try to read from HDFS paths `hdfs://namenode:8020/data/crypto/...` by default.
   Use `--use-local` with local JSON directories when Hadoop is not available.

4. Output Delta tables are written to `./lakehouse_data/{bronze|silver|gold}/...`.

5. To run inside a Spark cluster instead of local Python, use `spark-submit` and ensure
   Delta is available to the driver/executors.

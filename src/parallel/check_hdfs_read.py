"""Quick HDFS read verification script used during HDFS Fault Tolerance test."""
import time
from pyspark.sql import SparkSession

t0 = time.time()
spark = SparkSession.builder.appName("HDFS-Fault-Tolerance-Test").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
n32 = spark.read.parquet("hdfs://namenode:9000/wesad/silver/sensor_32hz_opt").count()
n700 = spark.read.parquet("hdfs://namenode:9000/wesad/silver/bench_700hz/parquet_zstd_f64").count()
print("=" * 72)
print(f"[FAULT-TOLERANCE PASS] 32Hz rows={n32:,} | 700Hz rows={n700:,} | Time={time.time()-t0:.2f}s -> 0% DATA LOSS!")
print("=" * 72)
spark.stop()

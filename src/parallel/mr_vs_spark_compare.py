"""
Step 4D - Direct Comparison: Hadoop MapReduce Streaming vs Apache Spark on 4,255,300-row 700 Hz HDFS Dataset.
Computes the exact same GROUP BY label aggregation (COUNT, AVG c_ecg, AVG c_eda, AVG c_resp)
and writes output/mr_vs_spark.json.
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType


SCHEMA_700HZ = StructType([
    StructField("subject_id", StringType(), False),
    StructField("sample_idx", LongType(), False),
    StructField("time_sec", DoubleType(), False),
    StructField("label", IntegerType(), False),
    StructField("c_ecg", DoubleType(), True),
    StructField("c_eda", DoubleType(), True),
    StructField("c_emg", DoubleType(), True),
    StructField("c_resp", DoubleType(), True),
    StructField("c_temp", DoubleType(), True),
    StructField("c_acc_x", DoubleType(), True),
    StructField("c_acc_y", DoubleType(), True),
    StructField("c_acc_z", DoubleType(), True),
])


def main():
    parser = argparse.ArgumentParser(description="Compare Hadoop MapReduce vs Apache Spark on 700Hz HDFS data")
    parser.add_argument("--mr-sec", type=float, required=True, help="Measured Hadoop MapReduce Streaming seconds")
    parser.add_argument("--hdfs-base", default="hdfs://namenode:9000/wesad")
    parser.add_argument("--output-dir", default="/opt/workspace/output")
    parser.add_argument("--master", default="spark://spark-master:7077")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("WESAD-MapReduce-vs-Spark-700Hz")
        .master(args.master)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.hadoop.dfs.replication", "2")
        .config("spark.hadoop.dfs.blocksize", "67108864")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    csv_path = f"{args.hdfs_base}/bronze/raw_700hz_s2"
    pq_path = f"{args.hdfs_base}/silver/bench_700hz/parquet_zstd_f64"

    # Warmup lightly
    _ = spark.read.parquet(pq_path).limit(10).collect()

    # 1. Apache Spark reading SAME Raw CSV 700Hz (fair apples-to-apples vs Hadoop MapReduce)
    t0 = time.time()
    res_csv = (
        spark.read.option("header", True).schema(SCHEMA_700HZ).csv(csv_path)
        .filter(F.col("label").isin([1, 2, 3, 4]))
        .groupBy("label")
        .agg(
            F.count("*").alias("count"),
            F.avg("c_ecg").alias("avg_ecg"),
            F.avg("c_eda").alias("avg_eda"),
            F.avg("c_resp").alias("avg_resp"),
        )
        .orderBy("label")
        .collect()
    )
    spark_csv_sec = round(time.time() - t0, 3)

    # 2. Apache Spark reading Compressed Parquet+Zstd 700Hz (full Big Data optimized stack)
    t1 = time.time()
    res_pq = (
        spark.read.parquet(pq_path)
        .filter(F.col("label").isin([1, 2, 3, 4]))
        .groupBy("label")
        .agg(
            F.count("*").alias("count"),
            F.avg("c_ecg").alias("avg_ecg"),
            F.avg("c_eda").alias("avg_eda"),
            F.avg("c_resp").alias("avg_resp"),
        )
        .orderBy("label")
        .collect()
    )
    spark_pq_sec = round(time.time() - t1, 3)

    sp_vs_mr_csv = round(args.mr_sec / max(spark_csv_sec, 0.001), 2)
    sp_vs_mr_pq = round(args.mr_sec / max(spark_pq_sec, 0.001), 2)

    payload = {
        "dataset": "S2 Raw 700 Hz on HDFS (4,255,300 rows, 374.23 MB CSV / 57.36 MB Parquet+Zstd)",
        "task": "Filter label IN (1,2,3,4) + GROUP BY label (COUNT, AVG c_ecg, AVG c_eda, AVG c_resp)",
        "comparison": [
            {
                "engine": "Hadoop MapReduce Streaming (CSV, Disk Shuffle)",
                "elapsed_sec": round(args.mr_sec, 3),
                "speedup_vs_mr": 1.0,
            },
            {
                "engine": "Apache Spark 4 Cores (Cùng nguồn CSV thô)",
                "elapsed_sec": spark_csv_sec,
                "speedup_vs_mr": sp_vs_mr_csv,
            },
            {
                "engine": "Apache Spark 4 Cores (Parquet + Zstd tối ưu)",
                "elapsed_sec": spark_pq_sec,
                "speedup_vs_mr": sp_vs_mr_pq,
            },
        ],
        "label_summary": [
            {
                "label": int(r["label"]),
                "count": int(r["count"]),
                "avg_ecg": round(float(r["avg_ecg"]), 6),
                "avg_eda": round(float(r["avg_eda"]), 6),
                "avg_resp": round(float(r["avg_resp"]), 6),
            }
            for r in res_pq
        ],
    }
    out_file = Path(args.output_dir) / "mr_vs_spark.json"
    out_file.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")

    print("\n" + "=" * 80)
    print(f"[OK] Hadoop MapReduce vs Apache Spark Benchmark saved -> {out_file}")
    for row in payload["comparison"]:
        print(f"  {row['engine']:<48s} | {row['elapsed_sec']:6.3f}s | Speedup vs MR = {row['speedup_vs_mr']:5.2f}x")
    print("=" * 80)
    spark.stop()


if __name__ == "__main__":
    main()

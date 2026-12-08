"""
Step 3A - Big Data Lossless & Schema-Optimized Compression Benchmark on Hadoop HDFS + Apache Spark.

Evaluates storage formats & compression codecs directly on HDFS:
  Dataset A: /wesad/bronze/multimodal_32hz (15 subjects, ~2.78M rows, ~338 MB CSV)
  Dataset B: /wesad/bronze/raw_700hz_s2    (S2 lossless 700 Hz, 4.25M rows, ~374 MB CSV)

Compares:
  1. CSV Uncompressed (baseline, splittable)
  2. CSV + Gzip       (row-based compression, NON-splittable -> hurts parallelism!)
  3. Parquet + Snappy (columnar lossless: RLE + Dictionary + Delta + Snappy, splittable)
  4. Parquet + Zstd   (columnar lossless + Zstandard high compression, splittable)
  5. ORC + Zlib       (Hadoop-native columnar lossless, splittable)
  6. Parquet + Zstd + Schema Optimization (int8 for label & wrist ACC [-128..127], float32 for ADC sensors)

Measures exact HDFS size (logical & replicated), Compression Ratio (CR), Space Saving (%),
Write time, Read+Aggregation time, and Spark Input Partitions (splittability proof).
Also persists the canonical Silver table: hdfs://namenode:9000/wesad/silver/sensor_32hz_opt
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ByteType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


SCHEMA_32HZ_F64 = StructType([
    StructField("subject_id", StringType(), False),
    StructField("time_sec", DoubleType(), False),
    StructField("label", IntegerType(), False),
    StructField("w_bvp", DoubleType(), True),
    StructField("w_bvp_std", DoubleType(), True),
    StructField("w_eda", DoubleType(), True),
    StructField("w_temp", DoubleType(), True),
    StructField("w_acc_x", DoubleType(), True),
    StructField("w_acc_y", DoubleType(), True),
    StructField("w_acc_z", DoubleType(), True),
    StructField("c_ecg", DoubleType(), True),
    StructField("c_ecg_std", DoubleType(), True),
    StructField("c_eda", DoubleType(), True),
    StructField("c_emg", DoubleType(), True),
    StructField("c_resp", DoubleType(), True),
    StructField("c_temp", DoubleType(), True),
    StructField("c_acc_x", DoubleType(), True),
    StructField("c_acc_y", DoubleType(), True),
    StructField("c_acc_z", DoubleType(), True),
])

SCHEMA_700HZ_F64 = StructType([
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


def build_spark(app_name: str, master: str | None) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.files.maxPartitionBytes", "67108864")  # 64 MB matching HDFS blocksize
        .config("spark.hadoop.dfs.replication", "2")
        .config("spark.hadoop.dfs.blocksize", "67108864")
    )
    if master:
        builder = builder.master(master)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def hdfs_dir_usage(spark: SparkSession, hdfs_path: str) -> dict:
    """Query exact logical & physical (replicated) bytes directly from Hadoop NameNode via JVM FileSystem."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(hdfs_path)
    fs = path.getFileSystem(conf)
    summary = fs.getContentSummary(path)
    logical_bytes = int(summary.getLength())
    physical_bytes = int(summary.getSpaceConsumed())
    file_count = int(summary.getFileCount())
    return {
        "logical_bytes": logical_bytes,
        "logical_mb": round(logical_bytes / (1024 ** 2), 2),
        "physical_bytes": physical_bytes,
        "physical_mb": round(physical_bytes / (1024 ** 2), 2),
        "file_count": file_count,
    }


def optimize_schema_32hz(df):
    """Downcast wasteful Float64/Int32 columns according to physical hardware sensor resolution (ADC 8-16 bit)."""
    return (
        df.withColumn("time_sec", F.col("time_sec").cast(FloatType()))
        .withColumn("label", F.col("label").cast(ByteType()))
        # Empatica E4 ACC is natively 8-bit integer [-128, 127]
        .withColumn("w_acc_x", F.round(F.col("w_acc_x")).cast(ByteType()))
        .withColumn("w_acc_y", F.round(F.col("w_acc_y")).cast(ByteType()))
        .withColumn("w_acc_z", F.round(F.col("w_acc_z")).cast(ByteType()))
        # ADC 12-16 bit physiological channels -> Float32 preserves > 7 significant digits (PRD < 0.0001%)
        .withColumn("w_bvp", F.col("w_bvp").cast(FloatType()))
        .withColumn("w_bvp_std", F.col("w_bvp_std").cast(FloatType()))
        .withColumn("w_eda", F.col("w_eda").cast(FloatType()))
        .withColumn("w_temp", F.col("w_temp").cast(FloatType()))
        .withColumn("c_ecg", F.col("c_ecg").cast(FloatType()))
        .withColumn("c_ecg_std", F.col("c_ecg_std").cast(FloatType()))
        .withColumn("c_eda", F.col("c_eda").cast(FloatType()))
        .withColumn("c_emg", F.col("c_emg").cast(FloatType()))
        .withColumn("c_resp", F.col("c_resp").cast(FloatType()))
        .withColumn("c_temp", F.col("c_temp").cast(FloatType()))
        .withColumn("c_acc_x", F.col("c_acc_x").cast(FloatType()))
        .withColumn("c_acc_y", F.col("c_acc_y").cast(FloatType()))
        .withColumn("c_acc_z", F.col("c_acc_z").cast(FloatType()))
    )


def optimize_schema_700hz(df):
    """Optimize 700 Hz raw chest table while keeping 100% of all 4,255,300 samples intact."""
    return (
        df.withColumn("sample_idx", F.col("sample_idx").cast(IntegerType()))
        .withColumn("time_sec", F.col("time_sec").cast(FloatType()))
        .withColumn("label", F.col("label").cast(ByteType()))
        .withColumn("c_ecg", F.col("c_ecg").cast(FloatType()))
        .withColumn("c_eda", F.col("c_eda").cast(FloatType()))
        .withColumn("c_emg", F.col("c_emg").cast(FloatType()))
        .withColumn("c_resp", F.col("c_resp").cast(FloatType()))
        .withColumn("c_temp", F.col("c_temp").cast(FloatType()))
        .withColumn("c_acc_x", F.col("c_acc_x").cast(FloatType()))
        .withColumn("c_acc_y", F.col("c_acc_y").cast(FloatType()))
        .withColumn("c_acc_z", F.col("c_acc_z").cast(FloatType()))
    )


def benchmark_format(
    spark: SparkSession,
    name: str,
    df_to_write,
    target_path: str,
    fmt: str,
    codec: str,
    splittable: bool,
    lossless_type: str,
    agg_cols: list[str],
    schema_for_csv=None,
    coalesce_one: bool = False,
    partition_by: str | None = None,
    skip_write: bool = False,
    cleanup_after: bool = False,
) -> dict:
    print(f"\n[COMPRESS] Running: {name} -> {target_path}")
    if skip_write:
        write_sec = 0.0
    else:
        t0 = time.time()
        out_df = df_to_write.coalesce(1) if coalesce_one else df_to_write
        writer = out_df.write.mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(partition_by)
        if fmt == "csv":
            writer = writer.option("header", True)
            if codec != "none":
                writer = writer.option("compression", codec)
            writer.csv(target_path)
        elif fmt == "parquet":
            writer.option("compression", codec).parquet(target_path)
        elif fmt == "orc":
            writer.option("compression", codec).orc(target_path)
        else:
            raise ValueError(fmt)
        write_sec = round(time.time() - t0, 3)

    usage = hdfs_dir_usage(spark, target_path)

    # Read back & measure analytical aggregation latency + actual Spark input partitions
    t1 = time.time()
    if fmt == "csv":
        reloaded = spark.read.option("header", True).schema(schema_for_csv).csv(target_path)
    elif fmt == "parquet":
        reloaded = spark.read.parquet(target_path)
    elif fmt == "orc":
        reloaded = spark.read.orc(target_path)
    else:
        raise ValueError(fmt)

    input_partitions = reloaded.rdd.getNumPartitions()
    agg_exprs = [F.count("*").alias("n")]
    for c in agg_cols:
        agg_exprs.append(F.avg(c).alias(f"avg_{c}"))
        agg_exprs.append(F.stddev(c).alias(f"std_{c}"))
    res = reloaded.groupBy("subject_id", "label").agg(*agg_exprs).collect()
    read_agg_sec = round(time.time() - t1, 3)
    total_rows = int(sum(r["n"] for r in res))

    print(
        f"  -> Size: {usage['logical_mb']} MB (HDFS x2: {usage['physical_mb']} MB) | "
        f"Write: {write_sec}s | Read+Agg: {read_agg_sec}s | Spark Partitions: {input_partitions} | Rows: {total_rows:,}"
    )

    if cleanup_after and not skip_write:
        jvm = spark._jvm
        conf = spark._jsc.hadoopConfiguration()
        p = jvm.org.apache.hadoop.fs.Path(target_path)
        p.getFileSystem(conf).delete(p, True)

    return {
        "name": name,
        "format": fmt,
        "codec": codec,
        "splittable": splittable,
        "lossless_type": lossless_type,
        "hdfs_path": target_path,
        "rows": total_rows,
        "logical_bytes": usage["logical_bytes"],
        "logical_mb": usage["logical_mb"],
        "physical_mb_repl2": usage["physical_mb"],
        "file_count": usage["file_count"],
        "input_partitions": input_partitions,
        "write_sec": write_sec,
        "read_agg_sec": read_agg_sec,
    }


def enrich_ratios(records: list[dict]) -> list[dict]:
    base_bytes = records[0]["logical_bytes"]
    base_read = records[0]["read_agg_sec"]
    for rec in records:
        rec["compression_ratio"] = round(base_bytes / max(rec["logical_bytes"], 1), 2)
        rec["space_saving_pct"] = round((1.0 - rec["logical_bytes"] / max(base_bytes, 1)) * 100.0, 2)
        rec["read_speedup_x"] = round(base_read / max(rec["read_agg_sec"], 0.001), 2)
    return records


def main():
    parser = argparse.ArgumentParser(description="HDFS Lossless & Schema-Optimized Compression Benchmark")
    parser.add_argument("--hdfs-base", default="hdfs://namenode:9000/wesad")
    parser.add_argument("--output-dir", default="/opt/workspace/output")
    parser.add_argument("--master", default="spark://spark-master:7077")
    args = parser.parse_args()

    spark = build_spark("WESAD-Compression-Benchmark", args.master)
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    # ==========================================================
    # DATASET A: MULTIMODAL 32 HZ (15 SUBJECTS, ~2.78M ROWS)
    # ==========================================================
    bronze_32 = f"{args.hdfs_base}/bronze/multimodal_32hz"
    bench_32_root = f"{args.hdfs_base}/silver/bench_32hz"
    silver_opt_32 = f"{args.hdfs_base}/silver/sensor_32hz_opt"

    df32_raw = spark.read.option("header", True).schema(SCHEMA_32HZ_F64).csv(bronze_32)
    df32_opt = optimize_schema_32hz(df32_raw)
    agg_32 = ["w_eda", "w_bvp", "w_temp", "c_ecg"]

    results_32 = [
        benchmark_format(
            spark, "CSV (Uncompressed - Baseline)", df32_raw, bronze_32,
            "csv", "none", True, "Raw Text Baseline", agg_32, schema_for_csv=SCHEMA_32HZ_F64, skip_write=True
        ),
        benchmark_format(
            spark, "CSV + Gzip (Row Compression, Multi-file)", df32_raw, f"{bench_32_root}/csv_gzip",
            "csv", "gzip", False, "Bit-Exact Lossless", agg_32, schema_for_csv=SCHEMA_32HZ_F64, coalesce_one=False, cleanup_after=True
        ),
        benchmark_format(
            spark, "Parquet + Snappy (Float64)", df32_raw, f"{bench_32_root}/parquet_snappy_f64",
            "parquet", "snappy", True, "Bit-Exact Lossless", agg_32, cleanup_after=True
        ),
        benchmark_format(
            spark, "Parquet + Zstd (Float64)", df32_raw, f"{bench_32_root}/parquet_zstd_f64",
            "parquet", "zstd", True, "Bit-Exact Lossless", agg_32
        ),
        benchmark_format(
            spark, "ORC + Zlib (Float64)", df32_raw, f"{bench_32_root}/orc_zlib_f64",
            "orc", "zlib", True, "Bit-Exact Lossless", agg_32, cleanup_after=True
        ),
        benchmark_format(
            spark, "Parquet + Zstd + Schema Opt (Int8/Float32, Partitioned)", df32_opt, silver_opt_32,
            "parquet", "zstd", True, "Signal-Preserving (ADC-Exact)", agg_32, partition_by="subject_id"
        ),
    ]
    results_32 = enrich_ratios(results_32)

    # ==========================================================
    # DATASET B: RAW 700 HZ S2 (100% LOSSLESS, 4.25M ROWS, 1 FILE)
    # ==========================================================
    bronze_700 = f"{args.hdfs_base}/bronze/raw_700hz_s2"
    bench_700_root = f"{args.hdfs_base}/silver/bench_700hz"

    df700_raw = spark.read.option("header", True).schema(SCHEMA_700HZ_F64).csv(bronze_700)
    df700_opt = optimize_schema_700hz(df700_raw)
    agg_700 = ["c_ecg", "c_eda", "c_emg", "c_resp"]

    results_700 = [
        benchmark_format(
            spark, "CSV 700Hz (Uncompressed, 6 HDFS Blocks)", df700_raw, bronze_700,
            "csv", "none", True, "Raw Text Baseline", agg_700, schema_for_csv=SCHEMA_700HZ_F64, skip_write=True
        ),
        benchmark_format(
            spark, "CSV 700Hz + Gzip (1 File, NON-Splittable)", df700_raw, f"{bench_700_root}/csv_gzip",
            "csv", "gzip", False, "Bit-Exact Lossless", agg_700, schema_for_csv=SCHEMA_700HZ_F64, coalesce_one=True, cleanup_after=True
        ),
        benchmark_format(
            spark, "Parquet 700Hz + Snappy (Float64)", df700_raw, f"{bench_700_root}/parquet_snappy_f64",
            "parquet", "snappy", True, "Bit-Exact Lossless", agg_700, cleanup_after=True
        ),
        benchmark_format(
            spark, "Parquet 700Hz + Zstd (Float64)", df700_raw, f"{bench_700_root}/parquet_zstd_f64",
            "parquet", "zstd", True, "Bit-Exact Lossless", agg_700
        ),
        benchmark_format(
            spark, "Parquet 700Hz + Zstd + Schema Opt (Int8/Float32)", df700_opt, f"{bench_700_root}/parquet_zstd_opt",
            "parquet", "zstd", True, "Signal-Preserving (ADC-Exact)", agg_700
        ),
    ]
    results_700 = enrich_ratios(results_700)

    payload = {
        "spark_master": spark.sparkContext.master,
        "hdfs_blocksize_mb": 64,
        "hdfs_replication": 2,
        "dataset_32hz": results_32,
        "dataset_700hz": results_700,
    }
    out_file = out_dir / "compression_benchmark.json"
    with open(out_file, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)

    print("\n" + "=" * 78)
    print(f"[OK] Compression benchmark finished! Saved -> {out_file}")
    print("\nSUMMARY - MULTIMODAL 32 HZ (15 SUBJECTS):")
    for r in results_32:
        print(
            f"  {r['name']:<55s} | {r['logical_mb']:6.2f} MB | CR={r['compression_ratio']:5.2f}x "
            f"| Save={r['space_saving_pct']:5.1f}% | Read={r['read_agg_sec']:5.2f}s | Parts={r['input_partitions']}"
        )
    print("\nSUMMARY - RAW 700 HZ LOSSLESS (S2 - 4,255,300 ROWS):")
    for r in results_700:
        print(
            f"  {r['name']:<55s} | {r['logical_mb']:6.2f} MB | CR={r['compression_ratio']:5.2f}x "
            f"| Save={r['space_saving_pct']:5.1f}% | Read={r['read_agg_sec']:5.2f}s | Parts={r['input_partitions']}"
        )
    print("=" * 78)
    spark.stop()


if __name__ == "__main__":
    main()

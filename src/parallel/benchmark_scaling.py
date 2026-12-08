"""
Step 4B - Comprehensive Parallel Processing Benchmarks (Hadoop HDFS + Apache Spark vs Single-Node Pandas):

Runs 5 quantitative Big Data experiments and writes output/parallel_benchmark.json:
  1. Strong Scaling (Speedup & Efficiency):
     Same heavy workload (Filter valid states + Derived magnitudes + 60s/10s Sliding Window aggregation
     across all 15 subjects / 2.78M rows) executed under:
       - Single-node Pandas (1 CPU core, sequential)
       - Apache Spark Cluster: 1 Core  (--total-executor-cores 1)
       - Apache Spark Cluster: 2 Cores (--total-executor-cores 2 across 2 Workers)
       - Apache Spark Cluster: 4 Cores (--total-executor-cores 4 across 2 Workers)
  2. Partition Pruning Benchmark:
     Filtering subject_id='S2' on Unpartitioned Parquet vs Partitioned Parquet (partitionBy subject_id).
  3. In-Memory Caching Benchmark:
     4 repeated multi-channel aggregations without cache vs with persist(MEMORY_AND_DISK).
  4. Broadcast Join vs Shuffle SortMergeJoin:
     Joining 2.78M rows with subjects_metadata.csv with forced SortMergeJoin vs BroadcastHashJoin.
  5. Shuffle Partitions Tuning (4 vs 8 vs 16 vs 32) on 4-core Spark cluster.

Usage (inside wesad-spark-master):
  python3 /opt/workspace/src/parallel/benchmark_scaling.py
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd


def run_pandas_single_thread(bronze_dir: Path) -> dict:
    """Sequential single-core Pandas baseline for the exact same Sliding Window 60s/10s workload."""
    print("\n[EXP 1 - BASELINE] Running Single-Thread Pandas on 15 CSV files (2.78M rows)...")
    t0 = time.time()
    csv_files = sorted(bronze_dir.glob("S*.csv"))
    total_windows = 0
    total_valid_rows = 0

    for fp in csv_files:
        df = pd.read_csv(fp)
        df = df[df["label"].isin([1, 2, 3, 4])].dropna(subset=["w_eda", "w_temp", "w_bvp", "w_acc_x", "w_acc_y", "w_acc_z"])
        df = df[(df["w_temp"].between(20.0, 45.0)) & (df["w_eda"] >= 0.0)]
        total_valid_rows += len(df)
        df["is_stress"] = (df["label"] == 2).astype(np.int8)
        df["w_acc_mag"] = np.sqrt(df["w_acc_x"] ** 2 + df["w_acc_y"] ** 2 + df["w_acc_z"] ** 2)

        # Overlapping 60s / 10s stride windows (6 overlapping slots per row)
        max_w = np.floor(df["time_sec"].values / 10.0).astype(np.int32)
        frames = []
        for offset in range(6):
            w_id = max_w - offset
            mask = w_id >= 0
            sub = df.loc[mask, ["w_eda", "w_bvp", "w_temp", "w_acc_mag", "c_ecg", "c_eda", "is_stress"]].copy()
            sub["window_id"] = w_id[mask]
            frames.append(sub)
        exploded = pd.concat(frames, ignore_index=True)
        agg = exploded.groupby("window_id").agg(
            n=("w_eda", "count"),
            w_eda_mean=("w_eda", "mean"),
            w_eda_std=("w_eda", "std"),
            w_bvp_std=("w_bvp", "std"),
            w_temp_mean=("w_temp", "mean"),
            w_acc_mean=("w_acc_mag", "mean"),
            c_ecg_std=("c_ecg", "std"),
            c_eda_mean=("c_eda", "mean"),
            stress_ratio=("is_stress", "mean"),
        )
        agg = agg[agg["n"] >= 960]
        total_windows += len(agg)

    elapsed = round(time.time() - t0, 3)
    print(f"  -> Pandas Single-Thread: {elapsed}s | Valid rows: {total_valid_rows:,} | Windows: {total_windows:,}")
    return {
        "engine": "Pandas (Single-Core Sequential)",
        "cores": 1,
        "elapsed_sec": elapsed,
        "valid_rows": int(total_valid_rows),
        "windows": int(total_windows),
    }


def spark_worker_task(mode: str, hdfs_base: str, cores: int, out_tmp: Path):
    """Executed inside spark-submit with exact --total-executor-cores."""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark import StorageLevel

    spark = (
        SparkSession.builder.appName(f"WESAD-Bench-{mode}-{cores}cores")
        .master("spark://spark-master:7077")
        .config("spark.cores.max", str(cores))
        .config("spark.sql.shuffle.partitions", str(max(cores * 2, 4)))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    silver_opt = f"{hdfs_base}/silver/sensor_32hz_opt"
    silver_unpart = f"{hdfs_base}/silver/bench_32hz/parquet_zstd_f64"
    meta_path = f"{hdfs_base}/bronze/metadata/subjects_metadata.csv"

    def _run_sliding_workload(shuffle_parts: int | None = None) -> tuple[float, int]:
        if shuffle_parts is not None:
            spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_parts))
        t0 = time.time()
        df = (
            spark.read.parquet(silver_opt)
            .filter(F.col("label").isin([1, 2, 3, 4]))
            .na.drop(subset=["w_eda", "w_temp", "w_bvp", "w_acc_x", "w_acc_y", "w_acc_z"])
            .filter((F.col("w_temp").between(20.0, 45.0)) & (F.col("w_eda") >= 0.0))
            .withColumn("is_stress", F.when(F.col("label") == 2, F.lit(1)).otherwise(F.lit(0)))
            .withColumn(
                "w_acc_mag",
                F.sqrt(
                    F.col("w_acc_x").cast("double") ** 2
                    + F.col("w_acc_y").cast("double") ** 2
                    + F.col("w_acc_z").cast("double") ** 2
                ),
            )
            .withColumn("max_w", F.floor(F.col("time_sec") / F.lit(10.0)).cast("int"))
            .withColumn("min_w", F.greatest(F.lit(0), F.col("max_w") - F.lit(5)))
            .withColumn("window_id", F.explode(F.sequence(F.col("min_w"), F.col("max_w"))))
        )
        res = (
            df.groupBy("subject_id", "window_id")
            .agg(
                F.count("*").alias("n"),
                F.avg("w_eda").alias("w_eda_mean"),
                F.stddev("w_eda").alias("w_eda_std"),
                F.stddev("w_bvp").alias("w_bvp_std"),
                F.avg("w_temp").alias("w_temp_mean"),
                F.avg("w_acc_mag").alias("w_acc_mean"),
                F.stddev("c_ecg").alias("c_ecg_std"),
                F.avg("c_eda").alias("c_eda_mean"),
                F.avg("is_stress").alias("stress_ratio"),
            )
            .filter(F.col("n") >= 960)
        )
        cnt = res.count()
        return round(time.time() - t0, 3), int(cnt)

    result = {}
    if mode == "scaling":
        # Warmup JVM lightly then time cleanly
        _ = spark.read.parquet(silver_opt).limit(10).collect()
        elapsed, win_cnt = _run_sliding_workload(shuffle_parts=8)
        result = {
            "engine": f"Apache Spark ({cores} Core{'s' if cores > 1 else ''})",
            "cores": cores,
            "elapsed_sec": elapsed,
            "windows": win_cnt,
        }
        print(f"  -> Spark ({cores} cores): {elapsed}s | Windows: {win_cnt:,}")

    elif mode == "optimizations":
        # --- EXP 2: Partition Pruning (Single Subject Query S2) ---
        _ = spark.read.parquet(silver_unpart).limit(5).collect()
        t0 = time.time()
        c_unpart = (
            spark.read.parquet(silver_unpart)
            .filter(F.col("subject_id") == "S2")
            .groupBy("label")
            .agg(F.avg("w_eda"), F.stddev("c_ecg"), F.count("*"))
            .collect()
        )
        t_unpart = round(time.time() - t0, 3)

        t1 = time.time()
        c_part = (
            spark.read.parquet(silver_opt)
            .filter(F.col("subject_id") == "S2")
            .groupBy("label")
            .agg(F.avg("w_eda"), F.stddev("c_ecg"), F.count("*"))
            .collect()
        )
        t_part = round(time.time() - t1, 3)
        pruning_speedup = round(t_unpart / max(t_part, 0.001), 2)
        print(f"[EXP 2 - PARTITION PRUNING] Unpartitioned: {t_unpart}s | Partitioned(subject_id): {t_part}s | Speedup: {pruning_speedup}x")

        # --- EXP 3: In-Memory Caching vs No-Cache (4 repeated queries) ---
        def _four_queries(df_in):
            df_in.groupBy("label").agg(F.avg("w_eda"), F.stddev("w_eda")).collect()
            df_in.groupBy("subject_id").agg(F.avg("w_temp"), F.max("w_bvp")).collect()
            df_in.filter(F.col("label") == 2).agg(F.avg("c_ecg"), F.stddev("c_eda")).collect()
            df_in.groupBy("subject_id", "label").agg(F.count("*"), F.avg("c_resp")).collect()

        df_base = spark.read.parquet(silver_opt).filter(F.col("label").isin([1, 2, 3, 4]))
        t2 = time.time()
        _four_queries(df_base)
        t_nocache = round(time.time() - t2, 3)

        df_cached = spark.read.parquet(silver_opt).filter(F.col("label").isin([1, 2, 3, 4])).persist(StorageLevel.MEMORY_AND_DISK)
        t3 = time.time()
        _four_queries(df_cached)
        t_cache_total = round(time.time() - t3, 3)
        t4 = time.time()
        _four_queries(df_cached)
        t_cache_warm = round(time.time() - t4, 3)
        df_cached.unpersist()
        cache_speedup = round(t_nocache / max(t_cache_warm, 0.001), 2)
        print(f"[EXP 3 - CACHING] No-Cache: {t_nocache}s | Cache(1st+4q): {t_cache_total}s | Cache(warm 4q): {t_cache_warm}s | Warm Speedup: {cache_speedup}x")

        # --- EXP 4: Broadcast Join vs Forced Shuffle SortMergeJoin ---
        meta = spark.read.option("header", True).option("inferSchema", True).csv(meta_path)
        df_j = spark.read.parquet(silver_opt).select("subject_id", "label", "w_eda", "w_temp", "c_ecg")

        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        t5 = time.time()
        df_j.join(meta, on="subject_id", how="inner").groupBy("gender", "label").agg(F.avg("w_eda"), F.avg("bmi")).collect()
        t_shuffle_join = round(time.time() - t5, 3)

        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")
        t6 = time.time()
        df_j.join(F.broadcast(meta), on="subject_id", how="inner").groupBy("gender", "label").agg(F.avg("w_eda"), F.avg("bmi")).collect()
        t_broadcast_join = round(time.time() - t6, 3)
        join_speedup = round(t_shuffle_join / max(t_broadcast_join, 0.001), 2)
        print(f"[EXP 4 - JOIN] SortMergeJoin (Shuffle): {t_shuffle_join}s | BroadcastHashJoin: {t_broadcast_join}s | Speedup: {join_speedup}x")

        # --- EXP 5: Shuffle Partitions Tuning (4 vs 8 vs 16 vs 32) ---
        shuffle_tuning = []
        for sp in [4, 8, 16, 32]:
            sec, wc = _run_sliding_workload(shuffle_parts=sp)
            shuffle_tuning.append({"shuffle_partitions": sp, "elapsed_sec": sec, "windows": wc})
            print(f"[EXP 5 - SHUFFLE TUNING] shuffle.partitions={sp:2d} -> {sec}s")

        result = {
            "partition_pruning": {
                "unpartitioned_sec": t_unpart,
                "partitioned_sec": t_part,
                "speedup_x": pruning_speedup,
                "subjects_scanned_unpartitioned": 15,
                "subjects_scanned_partitioned": 1,
            },
            "caching": {
                "no_cache_4queries_sec": t_nocache,
                "cached_first_pass_sec": t_cache_total,
                "cached_warm_4queries_sec": t_cache_warm,
                "warm_speedup_x": cache_speedup,
            },
            "join_optimization": {
                "sort_merge_shuffle_sec": t_shuffle_join,
                "broadcast_hash_sec": t_broadcast_join,
                "speedup_x": join_speedup,
            },
            "shuffle_partitions_tuning": shuffle_tuning,
        }

    out_tmp.write_text(json.dumps(result, indent=2), encoding="utf-8")
    spark.stop()


def orchestrate(hdfs_base: str, bronze_dir: Path, output_dir: Path):
    output_dir.mkdir(parents=True, exist_ok=True)
    tmp_dir = output_dir / "_tmp_bench"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    script_path = Path(__file__).resolve()

    # 1. Pandas Single-Thread Baseline
    pandas_res = run_pandas_single_thread(bronze_dir)

    # 2. Spark Strong Scaling: 1 Core, 2 Cores, 4 Cores (real cluster submissions)
    scaling_results = [pandas_res]
    for cores in [1, 2, 4]:
        print(f"\n[EXP 1 - SPARK SCALING] Submitting real Spark cluster job with {cores} core(s)...")
        tmp_json = tmp_dir / f"scaling_{cores}.json"
        cmd = [
            "/opt/spark/bin/spark-submit",
            "--master", "spark://spark-master:7077",
            "--total-executor-cores", str(cores),
            "--driver-memory", "2g",
            "--executor-memory", "1536m",
            str(script_path),
            "--worker-mode", "scaling",
            "--cores", str(cores),
            "--hdfs-base", hdfs_base,
            "--tmp-out", str(tmp_json),
        ]
        subprocess.run(cmd, check=True)
        scaling_results.append(json.loads(tmp_json.read_text(encoding="utf-8")))

    # Compute Speedup & Parallel Efficiency relative to Pandas and Spark 1-Core
    t_pandas = pandas_res["elapsed_sec"]
    t_spark1 = next(r["elapsed_sec"] for r in scaling_results if r["engine"].startswith("Apache Spark (1"))
    for r in scaling_results:
        r["speedup_vs_pandas"] = round(t_pandas / max(r["elapsed_sec"], 0.001), 2)
        if r["engine"].startswith("Apache Spark"):
            sp = round(t_spark1 / max(r["elapsed_sec"], 0.001), 2)
            r["spark_speedup"] = sp
            r["parallel_efficiency_pct"] = round((sp / r["cores"]) * 100.0, 1)
        else:
            r["spark_speedup"] = None
            r["parallel_efficiency_pct"] = None

    # 3. Spark Optimizations (Partition Pruning, Caching, Broadcast Join, Shuffle Tuning) on full 4 cores
    print("\n[EXP 2-5] Running Spark Optimization Benchmarks on 4 Cores (2 Workers)...")
    opt_json = tmp_dir / "optimizations.json"
    cmd_opt = [
        "/opt/spark/bin/spark-submit",
        "--master", "spark://spark-master:7077",
        "--total-executor-cores", "4",
        "--driver-memory", "2g",
        "--executor-memory", "1536m",
        str(script_path),
        "--worker-mode", "optimizations",
        "--cores", "4",
        "--hdfs-base", hdfs_base,
        "--tmp-out", str(opt_json),
    ]
    subprocess.run(cmd_opt, check=True)
    opt_res = json.loads(opt_json.read_text(encoding="utf-8"))

    payload = {
        "cluster_spec": {
            "hdfs_nodes": "1 NameNode + 2 DataNodes (replication=2, block=64MB)",
            "spark_nodes": "1 Master + 2 Workers (4 Cores, 4 GB RAM total)",
            "dataset": "WESAD 15 Subjects @ 32 Hz (2,779,776 rows -> Sliding Window 60s/10s)",
        },
        "strong_scaling": scaling_results,
        **opt_res,
    }
    out_file = output_dir / "parallel_benchmark.json"
    out_file.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")

    print("\n" + "=" * 78)
    print(f"[OK] Parallel Benchmark finished! Saved -> {out_file}")
    print("\nEXP 1 - STRONG SCALING SUMMARY:")
    for r in scaling_results:
        eff = f"{r['parallel_efficiency_pct']}%" if r["parallel_efficiency_pct"] is not None else "baseline"
        sp = f"{r['spark_speedup']}x" if r["spark_speedup"] is not None else "-"
        print(
            f"  {r['engine']:<35s} | Time={r['elapsed_sec']:6.2f}s | vs Pandas={r['speedup_vs_pandas']:5.2f}x "
            f"| Spark Speedup={sp:<6s} | Efficiency={eff}"
        )
    print("\nEXP 2 - PARTITION PRUNING:", opt_res["partition_pruning"])
    print("EXP 3 - IN-MEMORY CACHING:", opt_res["caching"])
    print("EXP 4 - BROADCAST VS SHUFFLE JOIN:", opt_res["join_optimization"])
    print("EXP 5 - SHUFFLE PARTITIONS TUNING:", opt_res["shuffle_partitions_tuning"])
    print("=" * 78)


def main():
    parser = argparse.ArgumentParser(description="Parallel Processing Benchmark Suite")
    parser.add_argument("--hdfs-base", default="hdfs://namenode:9000/wesad")
    parser.add_argument("--bronze-dir", type=Path, default=Path("/opt/workspace/data/bronze/multimodal_32hz"))
    parser.add_argument("--output-dir", type=Path, default=Path("/opt/workspace/output"))
    parser.add_argument("--worker-mode", default=None, choices=[None, "scaling", "optimizations"])
    parser.add_argument("--cores", type=int, default=4)
    parser.add_argument("--tmp-out", type=Path, default=None)
    args = parser.parse_args()

    if args.worker_mode:
        spark_worker_task(args.worker_mode, args.hdfs_base, args.cores, args.tmp_out)
    else:
        orchestrate(args.hdfs_base, args.bronze_dir, args.output_dir)


if __name__ == "__main__":
    main()

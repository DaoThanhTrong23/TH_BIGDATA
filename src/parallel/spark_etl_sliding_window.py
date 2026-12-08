"""
Step 4A - Distributed Apache Spark Parallel ETL (Silver -> Gold Sliding Window 60s/10s)
Demonstrates:
  - Reading Partitioned Parquet+Zstd from Hadoop HDFS
  - Broadcast Join (zero-shuffle join with 15-subject demographic metadata)
  - Distributed Sliding Window feature engineering (60s window / 10s stride across 2.78M rows)
  - Writing Gold Parquet to HDFS + compact artifacts to output/ for Dashboard & ML validation
  - Exporting Spark Catalyst Execution Plans (Column Pruning, Partition Pruning, Predicate Pushdown, BroadcastHashJoin)
"""

from __future__ import annotations

import argparse
import io
import json
import sys
import time
from contextlib import redirect_stdout
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel


def build_spark(app_name: str, master: str | None, shuffle_partitions: int = 8) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.hadoop.dfs.replication", "2")
        .config("spark.hadoop.dfs.blocksize", "67108864")
    )
    if master:
        builder = builder.master(master)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def capture_explain(df, title: str) -> str:
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode="formatted")
    return f"{'=' * 78}\n{title}\n{'=' * 78}\n{buf.getvalue()}\n"


def main():
    parser = argparse.ArgumentParser(description="Distributed Spark ETL Silver -> Gold + Catalyst Explain Plans")
    parser.add_argument("--hdfs-base", default="hdfs://namenode:9000/wesad")
    parser.add_argument("--output-dir", default="/opt/workspace/output")
    parser.add_argument("--master", default="spark://spark-master:7077")
    parser.add_argument("--window-sec", type=int, default=60)
    parser.add_argument("--stride-sec", type=int, default=10)
    args = parser.parse_args()

    t_start = time.time()
    spark = build_spark("WESAD-Spark-Parallel-ETL-Gold", args.master, shuffle_partitions=8)
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    silver_path = f"{args.hdfs_base}/silver/sensor_32hz_opt"
    meta_path = f"{args.hdfs_base}/bronze/metadata/subjects_metadata.csv"
    gold_path = f"{args.hdfs_base}/gold/window_features"

    silver_raw = spark.read.parquet(silver_path)
    meta_df = spark.read.option("header", True).option("inferSchema", True).csv(meta_path)

    # ==========================================================
    # 1. CAPTURE CATALYST OPTIMIZER PLANS (PRUNING + PUSHDOWN + BROADCAST)
    # ==========================================================
    plan_sections = []

    q_pruning = (
        silver_raw
        .filter((F.col("subject_id") == "S2") & (F.col("label") == 2))
        .select("subject_id", "time_sec", "w_eda", "c_ecg")
    )
    plan_sections.append(capture_explain(
        q_pruning,
        "PLAN 1: Partition Pruning (subject_id='S2') + Predicate Pushdown (label=2) + Column Pruning (4/19 cols)"
    ))

    # Clean valid physiological states (1=Baseline, 2=Stress, 3=Amusement, 4=Meditation) + Broadcast Join metadata
    state_expr = (
        F.when(F.col("label") == 1, F.lit("Baseline"))
        .when(F.col("label") == 2, F.lit("Stress"))
        .when(F.col("label") == 3, F.lit("Amusement"))
        .when(F.col("label") == 4, F.lit("Meditation"))
        .otherwise(F.lit("Other"))
    )

    silver_clean = (
        silver_raw
        .filter(F.col("label").isin([1, 2, 3, 4]))
        .na.drop(subset=["w_eda", "w_temp", "w_bvp", "w_acc_x", "w_acc_y", "w_acc_z"])
        .filter((F.col("w_temp").between(20.0, 45.0)) & (F.col("w_eda") >= 0.0))
        .withColumn("state_name", state_expr)
        .withColumn("is_stress", F.when(F.col("label") == 2, F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "w_acc_mag",
            F.sqrt(
                F.col("w_acc_x").cast("double") ** 2
                + F.col("w_acc_y").cast("double") ** 2
                + F.col("w_acc_z").cast("double") ** 2
            ),
        )
        .withColumn(
            "c_acc_mag",
            F.sqrt(
                F.col("c_acc_x").cast("double") ** 2
                + F.col("c_acc_y").cast("double") ** 2
                + F.col("c_acc_z").cast("double") ** 2
            ),
        )
        .withColumn("sec_bucket", F.floor(F.col("time_sec")).cast("int"))
        .join(F.broadcast(meta_df.select("subject_id", "age", "bmi", "gender")), on="subject_id", how="left")
    )

    plan_sections.append(capture_explain(
        silver_clean,
        "PLAN 2: BroadcastHashJoin (Zero-Shuffle Join with Subjects Metadata)"
    ))

    # Cache in memory across 2 workers for multi-use (Gold sliding window + 1Hz timeline + EDA summaries)
    silver_clean.persist(StorageLevel.MEMORY_AND_DISK)
    silver_count = silver_clean.count()
    print(f"[SILVER] Clean valid-state rows cached in Spark cluster: {silver_count:,}")

    # ==========================================================
    # 2. DISTRIBUTED SLIDING WINDOW FEATURE ENGINEERING (60s / 10s STRIDE)
    # ==========================================================
    t_win = time.time()
    steps_per_win = args.window_sec // args.stride_sec

    windowed = (
        silver_clean
        .withColumn("max_w", F.floor(F.col("time_sec") / F.lit(args.stride_sec)).cast("int"))
        .withColumn("min_w", F.greatest(F.lit(0), F.col("max_w") - F.lit(steps_per_win - 1)))
        .withColumn("window_id", F.explode(F.sequence(F.col("min_w"), F.col("max_w"))))
        .withColumn("window_start_sec", F.col("window_id") * F.lit(args.stride_sec))
    )

    gold_features = (
        windowed.groupBy("subject_id", "window_id", "window_start_sec", "age", "bmi", "gender")
        .agg(
            F.count("*").alias("sample_count"),
            F.round(F.avg("is_stress")).cast("int").alias("is_stress"),
            F.avg("is_stress").alias("stress_ratio"),
            F.expr("percentile_approx(label, 0.5)").cast("int").alias("label"),
            # Wrist Empatica E4
            F.avg("w_eda").alias("w_eda_mean"),
            F.stddev("w_eda").alias("w_eda_std"),
            F.min("w_eda").alias("w_eda_min"),
            F.max("w_eda").alias("w_eda_max"),
            (F.max("w_eda") - F.min("w_eda")).alias("w_eda_range"),
            F.avg("w_bvp").alias("w_bvp_mean"),
            F.stddev("w_bvp").alias("w_bvp_std"),
            F.avg("w_bvp_std").alias("w_bvp_hf_std"),
            F.sqrt(F.avg(F.col("w_bvp") ** 2)).alias("w_bvp_rms"),
            (F.max("w_bvp") - F.min("w_bvp")).alias("w_bvp_range"),
            F.avg("w_temp").alias("w_temp_mean"),
            F.stddev("w_temp").alias("w_temp_std"),
            (F.max("w_temp") - F.min("w_temp")).alias("w_temp_range"),
            F.avg("w_acc_mag").alias("w_acc_mag_mean"),
            F.stddev("w_acc_mag").alias("w_acc_mag_std"),
            F.max("w_acc_mag").alias("w_acc_mag_max"),
            # Chest RespiBAN
            F.avg("c_eda").alias("c_eda_mean"),
            F.stddev("c_eda").alias("c_eda_std"),
            F.avg("c_ecg_std").alias("c_ecg_activity"),
            F.stddev("c_resp").alias("c_resp_std"),
            F.avg("c_emg").alias("c_emg_mean"),
            F.avg("c_temp").alias("c_temp_mean"),
            F.stddev("c_acc_mag").alias("c_acc_mag_std"),
        )
        # Keep windows with >= 50% of expected 32 Hz samples (60s * 32Hz * 0.5 = 960)
        .filter(F.col("sample_count") >= int(args.window_sec * 16))
        .na.fill(0.0)
        .withColumn(
            "state_name",
            F.when(F.col("label") == 1, F.lit("Baseline"))
            .when(F.col("label") == 2, F.lit("Stress"))
            .when(F.col("label") == 3, F.lit("Amusement"))
            .otherwise(F.lit("Meditation")),
        )
    )

    plan_sections.append(capture_explain(
        gold_features,
        "PLAN 3: Distributed Sliding Window 60s/10s Aggregation (Explode + HashAggregate)"
    ))

    (out_dir / "spark_explain_plans.txt").write_text("\n".join(plan_sections), encoding="utf-8")

    gold_features.write.mode("overwrite").parquet(gold_path)
    gold_count = spark.read.parquet(gold_path).count()
    win_sec = round(time.time() - t_win, 2)
    print(f"[GOLD] Generated {gold_count:,} sliding-window feature vectors -> {gold_path} in {win_sec}s")

    # ==========================================================
    # 3. EXPORT COMPACT ARTIFACTS FOR STREAMLIT DASHBOARD
    # ==========================================================
    timeline_1hz = (
        silver_clean.groupBy("subject_id", "sec_bucket", "label", "state_name", "is_stress")
        .agg(
            F.round(F.avg("w_eda"), 4).alias("w_eda"),
            F.round(F.avg("w_temp"), 3).alias("w_temp"),
            F.round(F.avg("w_bvp_std"), 3).alias("w_bvp_activity"),
            F.round(F.avg("w_acc_mag"), 3).alias("w_acc_mag"),
            F.round(F.avg("c_eda"), 4).alias("c_eda"),
            F.round(F.avg("c_resp"), 4).alias("c_resp"),
        )
        .orderBy("subject_id", "sec_bucket")
    )
    timeline_1hz.toPandas().to_parquet(out_dir / "timeline_1hz.parquet", index=False)
    spark.read.parquet(gold_path).toPandas().to_parquet(out_dir / "gold_features.parquet", index=False)

    state_dist = (
        silver_clean.groupBy("state_name")
        .agg(
            F.count("*").alias("rows"),
            F.round(F.avg("w_eda"), 4).alias("avg_w_eda"),
            F.round(F.avg("w_temp"), 3).alias("avg_w_temp"),
            F.round(F.avg("w_bvp_std"), 3).alias("avg_w_bvp_std"),
            F.round(F.avg("w_acc_mag"), 3).alias("avg_w_acc_mag"),
        )
        .collect()
    )

    subj_summary = (
        spark.read.parquet(gold_path)
        .groupBy("subject_id", "age", "bmi", "gender")
        .agg(
            F.count("*").alias("windows"),
            F.round(F.avg("is_stress") * 100.0, 2).alias("stress_pct"),
            F.round(F.avg("w_eda_mean"), 4).alias("avg_eda"),
            F.round(F.avg("w_temp_mean"), 3).alias("avg_temp"),
        )
        .orderBy("subject_id")
        .collect()
    )

    eda_summary = {
        "silver_valid_rows": silver_count,
        "gold_windows": gold_count,
        "window_sec": args.window_sec,
        "stride_sec": args.stride_sec,
        "sliding_window_elapsed_sec": win_sec,
        "total_etl_sec": round(time.time() - t_start, 2),
        "state_distribution": [r.asDict() for r in state_dist],
        "subjects": [r.asDict() for r in subj_summary],
    }
    with open(out_dir / "eda_summary.json", "w", encoding="utf-8") as f:
        json.dump(eda_summary, f, indent=2, ensure_ascii=False)

    silver_clean.unpersist()
    print(f"[OK] Saved gold_features.parquet, timeline_1hz.parquet, eda_summary.json & spark_explain_plans.txt")
    spark.stop()


if __name__ == "__main__":
    main()

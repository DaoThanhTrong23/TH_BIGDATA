"""
Step 2 - WESAD Real Dataset Ingestion to Bronze Layer (for Hadoop HDFS):
  1. Parses real demographic metadata from WESAD/S*/S*_readme.txt -> data/bronze/metadata/subjects_metadata.csv
     (used later for Spark Broadcast Join).
  2. Extracts all 15 WESAD subjects (S2..S11, S13..S17) from S*.pkl at high frequency (default 32 Hz)
     preserving exact wrist ACC integer range [-128, 127], label [0..7], and chest/wrist sensor dynamics
     -> data/bronze/multimodal_32hz/S*.csv (~2.9M rows, ~480-550 MB CSV).
  3. Extracts 100% lossless raw 700 Hz chest signal for subject S2 (4,255,300 rows, ~380 MB in 1 single file)
     -> data/bronze/raw_700hz_s2/S2_chest_700hz.csv
     (demonstrates HDFS 64MB multi-block splitting & true lossless 700Hz compression vs lossy downsampling).
"""

from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor, as_completed
import gc
import json
import os
import re
import time
import pickle
from pathlib import Path
import numpy as np
import pandas as pd


BASE_DIR = Path(__file__).resolve().parent.parent.parent
DEFAULT_WESAD_DIR = BASE_DIR / "WESAD"
DEFAULT_BRONZE_DIR = BASE_DIR / "data" / "bronze"
DEFAULT_OUTPUT_DIR = BASE_DIR / "output"


def parse_readme_metadata(wesad_dir: Path) -> pd.DataFrame:
    rows = []
    for subj_dir in sorted(wesad_dir.glob("S*")):
        if not subj_dir.is_dir():
            continue
        subj_id = subj_dir.name
        readme = subj_dir / f"{subj_id}_readme.txt"
        if not readme.exists():
            continue
        text = readme.read_text(encoding="utf-8", errors="ignore")

        def _extract(pattern: str, default=None):
            m = re.search(pattern, text, flags=re.IGNORECASE)
            return m.group(1).strip() if m else default

        age = int(_extract(r"Age:\s*(\d+)", 0))
        height = float(_extract(r"Height\s*\(cm\):\s*([\d.]+)", 0))
        weight = float(_extract(r"Weight\s*\(kg\):\s*([\d.]+)", 0))
        gender = (_extract(r"Gender:\s*([A-Za-z]+)", "unknown") or "unknown").lower()
        hand = (_extract(r"Dominant hand:\s*([A-Za-z]+)", "unknown") or "unknown").lower()
        smoker = (_extract(r"Are you a smoker\?\s*([A-Za-z]+)", "NO") or "NO").upper()
        coffee = (_extract(r"Did you drink coffee today\?\s*([A-Za-z]+)", "NO") or "NO").upper()
        bmi = round(weight / ((height / 100.0) ** 2), 2) if height > 0 else 0.0

        rows.append({
            "subject_id": subj_id,
            "age": age,
            "height_cm": height,
            "weight_kg": weight,
            "bmi": bmi,
            "gender": gender,
            "dominant_hand": hand,
            "smoker": smoker,
            "coffee_today": coffee,
        })
    return pd.DataFrame(rows).sort_values("subject_id").reset_index(drop=True)


def bucket_aggregate_700hz(arr_1d: np.ndarray, n_target: int, agg: str = "mean") -> np.ndarray:
    """Fast vectorized aggregation from 700 Hz to n_target buckets without throwing away peak/std dynamics."""
    arr = np.asarray(arr_1d, dtype=np.float64).reshape(-1)
    edges = np.linspace(0, len(arr), n_target + 1).astype(np.int64)
    starts = edges[:-1]
    counts = np.maximum(edges[1:] - starts, 1)

    if agg == "mean":
        sums = np.add.reduceat(arr, starts)
        return sums / counts
    if agg == "abs_mean":
        sums = np.add.reduceat(np.abs(arr), starts)
        return sums / counts
    if agg == "std":
        s1 = np.add.reduceat(arr, starts) / counts
        s2 = np.add.reduceat(arr * arr, starts) / counts
        var = np.maximum(s2 - s1 * s1, 0.0)
        return np.sqrt(var)
    if agg == "mode_mid":
        mids = np.minimum((starts + edges[1:]) // 2, len(arr) - 1)
        return arr[mids].astype(np.int32)
    raise ValueError(f"Unsupported agg: {agg}")


def resample_wrist(arr: np.ndarray, src_hz: int, target_hz: int, agg: str = "mean") -> np.ndarray:
    arr = np.asarray(arr).reshape(-1)
    if src_hz == target_hz:
        return arr
    if src_hz > target_hz:
        factor = src_hz // target_hz
        n = (len(arr) // factor) * factor
        reshaped = arr[:n].reshape(-1, factor)
        if agg == "mean":
            return reshaped.mean(axis=1)
        if agg == "std":
            return reshaped.std(axis=1)
        raise ValueError(agg)
    factor = target_hz // src_hz
    return np.repeat(arr, factor)


def export_raw_700hz(subj_id: str, data: dict, out_dir: Path, chunk_size: int = 500_000) -> dict:
    """Export 100% lossless 700 Hz raw chest dataset in chunks so memory stays low."""
    t0 = time.time()
    out_dir.mkdir(parents=True, exist_ok=True)
    out_csv = out_dir / f"{subj_id}_chest_700hz.csv"

    chest = data["signal"]["chest"]
    labels = np.asarray(data["label"]).reshape(-1)
    acc = np.asarray(chest["ACC"])
    ecg = np.asarray(chest["ECG"]).reshape(-1)
    eda = np.asarray(chest["EDA"]).reshape(-1)
    emg = np.asarray(chest["EMG"]).reshape(-1)
    resp = np.asarray(chest["Resp"]).reshape(-1)
    temp = np.asarray(chest["Temp"]).reshape(-1)

    n = len(labels)
    if out_csv.exists():
        out_csv.unlink()

    for start in range(0, n, chunk_size):
        end = min(start + chunk_size, n)
        idx = np.arange(start, end, dtype=np.int64)
        df_chunk = pd.DataFrame({
            "subject_id": subj_id,
            "sample_idx": idx,
            "time_sec": np.round(idx / 700.0, 6),
            "label": labels[start:end].astype(np.int32),
            "c_ecg": np.round(ecg[start:end], 6),
            "c_eda": np.round(eda[start:end], 6),
            "c_emg": np.round(emg[start:end], 6),
            "c_resp": np.round(resp[start:end], 6),
            "c_temp": np.round(temp[start:end], 5),
            "c_acc_x": np.round(acc[start:end, 0], 5),
            "c_acc_y": np.round(acc[start:end, 1], 5),
            "c_acc_z": np.round(acc[start:end, 2], 5),
        })
        df_chunk.to_csv(out_csv, mode="a", header=(start == 0), index=False)

    elapsed = round(time.time() - t0, 2)
    size_mb = round(out_csv.stat().st_size / (1024 ** 2), 2)
    print(f"[RAW-700Hz] {subj_id}: {n:,} rows -> {out_csv.name} ({size_mb:.2f} MB) in {elapsed}s")
    return {"subject_id": subj_id, "rows": int(n), "size_mb": size_mb, "file": out_csv.name, "elapsed_sec": elapsed}


def process_subject_multimodal(pkl_path: Path, out_dir: Path, target_hz: int = 32, export_700hz_for: str | None = None, raw_700hz_dir: Path | None = None):
    t0 = time.time()
    subj_id = pkl_path.stem
    with open(pkl_path, "rb") as f:
        data = pickle.load(f, encoding="latin1")

    raw_700_info = None
    if export_700hz_for and subj_id == export_700hz_for and raw_700hz_dir is not None:
        raw_700_info = export_raw_700hz(subj_id, data, raw_700hz_dir)

    wrist = data["signal"]["wrist"]
    chest = data["signal"]["chest"]
    labels_700 = np.asarray(data["label"]).reshape(-1)

    # Wrist Empatica E4 aligned to target_hz (at 32Hz: ACC is exact 1:1 raw integers [-128..127])
    w_eda = resample_wrist(wrist["EDA"], 4, target_hz, "mean")
    w_temp = resample_wrist(wrist["TEMP"], 4, target_hz, "mean")
    w_bvp = resample_wrist(wrist["BVP"], 64, target_hz, "mean")
    w_bvp_std = resample_wrist(wrist["BVP"], 64, target_hz, "std") if 64 > target_hz else np.zeros_like(w_bvp)

    w_acc = np.asarray(wrist["ACC"])
    w_acc_x = resample_wrist(w_acc[:, 0], 32, target_hz, "mean")
    w_acc_y = resample_wrist(w_acc[:, 1], 32, target_hz, "mean")
    w_acc_z = resample_wrist(w_acc[:, 2], 32, target_hz, "mean")

    # Align chest 700 Hz -> target_hz using exact bucket length matching wrist duration
    n_target = min(len(w_eda), len(w_temp), len(w_bvp), len(w_acc_x))
    c_acc = np.asarray(chest["ACC"])

    c_ecg = bucket_aggregate_700hz(chest["ECG"], n_target, "mean")
    c_ecg_std = bucket_aggregate_700hz(chest["ECG"], n_target, "std")
    c_eda = bucket_aggregate_700hz(chest["EDA"], n_target, "mean")
    c_emg = bucket_aggregate_700hz(chest["EMG"], n_target, "abs_mean")
    c_resp = bucket_aggregate_700hz(chest["Resp"], n_target, "mean")
    c_temp = bucket_aggregate_700hz(chest["Temp"], n_target, "mean")
    c_acc_x = bucket_aggregate_700hz(c_acc[:, 0], n_target, "mean")
    c_acc_y = bucket_aggregate_700hz(c_acc[:, 1], n_target, "mean")
    c_acc_z = bucket_aggregate_700hz(c_acc[:, 2], n_target, "mean")
    lbl = bucket_aggregate_700hz(labels_700, n_target, "mode_mid")

    time_sec = np.arange(n_target, dtype=np.float64) / float(target_hz)

    df = pd.DataFrame({
        "subject_id": subj_id,
        "time_sec": np.round(time_sec, 5),
        "label": lbl.astype(np.int32),
        "w_bvp": np.round(w_bvp[:n_target], 4),
        "w_bvp_std": np.round(w_bvp_std[:n_target], 4),
        "w_eda": np.round(w_eda[:n_target], 5),
        "w_temp": np.round(w_temp[:n_target], 4),
        "w_acc_x": np.round(w_acc_x[:n_target], 2),
        "w_acc_y": np.round(w_acc_y[:n_target], 2),
        "w_acc_z": np.round(w_acc_z[:n_target], 2),
        "c_ecg": np.round(c_ecg, 5),
        "c_ecg_std": np.round(c_ecg_std, 5),
        "c_eda": np.round(c_eda, 5),
        "c_emg": np.round(c_emg, 5),
        "c_resp": np.round(c_resp, 5),
        "c_temp": np.round(c_temp, 4),
        "c_acc_x": np.round(c_acc_x, 4),
        "c_acc_y": np.round(c_acc_y, 4),
        "c_acc_z": np.round(c_acc_z, 4),
    })

    out_dir.mkdir(parents=True, exist_ok=True)
    out_csv = out_dir / f"{subj_id}.csv"
    df.to_csv(out_csv, index=False)

    elapsed = round(time.time() - t0, 2)
    size_mb = round(out_csv.stat().st_size / (1024 ** 2), 2)
    print(f"[BRONZE-{target_hz}Hz] {subj_id}: {n_target:,} rows -> {out_csv.name} ({size_mb:.2f} MB) in {elapsed}s")

    del data, df
    gc.collect()
    return {
        "subject_id": subj_id,
        "rows": int(n_target),
        "size_mb": size_mb,
        "elapsed_sec": elapsed,
    }, raw_700_info


def main():
    parser = argparse.ArgumentParser(description="Extract real WESAD .pkl dataset into Bronze CSVs for HDFS")
    parser.add_argument("--wesad-dir", type=Path, default=DEFAULT_WESAD_DIR)
    parser.add_argument("--bronze-dir", type=Path, default=DEFAULT_BRONZE_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--hz", type=int, default=32, choices=[4, 8, 16, 32], help="Multimodal aligned rate (default 32 Hz)")
    parser.add_argument("--raw-700hz-subject", type=str, default="S2", help="Subject exported at full lossless 700 Hz")
    parser.add_argument("--workers", type=int, default=min(4, os.cpu_count() or 2), help="Parallel worker processes for .pkl extraction")
    args = parser.parse_args()

    t_all = time.time()
    pkl_files = sorted(args.wesad_dir.glob("S*/S*.pkl"), key=lambda p: int(p.stem[1:]))
    if not pkl_files:
        raise FileNotFoundError(f"No WESAD S*/S*.pkl files found in {args.wesad_dir}")

    # 1. Subject metadata CSV (for Spark Broadcast Join)
    meta_dir = args.bronze_dir / "metadata"
    meta_dir.mkdir(parents=True, exist_ok=True)
    meta_df = parse_readme_metadata(args.wesad_dir)
    meta_csv = meta_dir / "subjects_metadata.csv"
    meta_df.to_csv(meta_csv, index=False)
    print(f"[METADATA] Saved {len(meta_df)} subjects demographic table -> {meta_csv}")

    # 2. Multimodal 32 Hz CSVs + 100% raw 700 Hz S2 file (parallelized across CPU workers)
    multi_dir = args.bronze_dir / f"multimodal_{args.hz}hz"
    raw700_dir = args.bronze_dir / f"raw_700hz_{args.raw_700hz_subject.lower()}"
    print(f"[INFO] Extracting {len(pkl_files)} WESAD subjects with {args.workers} parallel worker(s)...")

    subject_stats = []
    raw_700_info = None
    if args.workers <= 1:
        for pkl_path in pkl_files:
            st, r700 = process_subject_multimodal(
                pkl_path=pkl_path,
                out_dir=multi_dir,
                target_hz=args.hz,
                export_700hz_for=args.raw_700hz_subject,
                raw_700hz_dir=raw700_dir,
            )
            subject_stats.append(st)
            if r700:
                raw_700_info = r700
    else:
        with ProcessPoolExecutor(max_workers=args.workers) as ex:
            futs = [
                ex.submit(
                    process_subject_multimodal,
                    pkl_path,
                    multi_dir,
                    args.hz,
                    args.raw_700hz_subject,
                    raw700_dir,
                )
                for pkl_path in pkl_files
            ]
            for fut in as_completed(futs):
                st, r700 = fut.result()
                subject_stats.append(st)
                if r700:
                    raw_700_info = r700
        subject_stats.sort(key=lambda s: int(s["subject_id"][1:]))

    total_rows = sum(s["rows"] for s in subject_stats)
    total_mb = round(sum(s["size_mb"] for s in subject_stats), 2)
    total_sec = round(time.time() - t_all, 2)

    args.output_dir.mkdir(parents=True, exist_ok=True)
    summary = {
        "target_hz": args.hz,
        "num_subjects": len(subject_stats),
        "multimodal_total_rows": total_rows,
        "multimodal_total_csv_mb": total_mb,
        "raw_700hz_export": raw_700_info,
        "total_extract_sec": total_sec,
        "subjects": subject_stats,
    }
    with open(args.output_dir / "ingestion_summary.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)

    print("\n" + "=" * 68)
    print(f"[DONE] Multimodal {args.hz}Hz: {len(subject_stats)} subjects | {total_rows:,} rows | {total_mb:.2f} MB")
    if raw_700_info:
        print(f"[DONE] Raw 700Hz Lossless: {raw_700_info['subject_id']} | {raw_700_info['rows']:,} rows | {raw_700_info['size_mb']:.2f} MB")
    print(f"[DONE] Total elapsed: {total_sec}s | Summary saved to output/ingestion_summary.json")
    print("=" * 68)


if __name__ == "__main__":
    main()

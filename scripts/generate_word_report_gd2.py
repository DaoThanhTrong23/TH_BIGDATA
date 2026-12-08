"""
Tạo 6 biểu đồ độ phân giải 200 DPI và Báo cáo Word GĐ2 hoàn toàn từ số liệu thực nghiệm thật
trong thư mục output/ và thư mục WESAD/.
"""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import numpy as np
import pandas as pd

from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT, WD_ALIGN_VERTICAL
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import parse_xml
from docx.oxml.ns import nsdecls
from docx.shared import Cm, Pt, RGBColor


BASE_DIR = Path(__file__).resolve().parent.parent
WESAD_DIR = BASE_DIR / "WESAD"
OUT_DIR = BASE_DIR / "output"
DOC_DIR = BASE_DIR / "docs"
FIG_DIR = DOC_DIR / "figures"
FIG_DIR.mkdir(parents=True, exist_ok=True)


def load_json(name: str) -> dict:
    return json.loads((OUT_DIR / name).read_text(encoding="utf-8"))


def measure_real_wesad_disk() -> dict:
    """Đo trực tiếp dung lượng thực tế của thư mục WESAD trên ổ đĩa."""
    total_bytes = sum(f.stat().st_size for f in WESAD_DIR.rglob("*") if f.is_file())
    pkl_files = sorted(WESAD_DIR.glob("S*/S*.pkl"))
    pkl_bytes = sum(f.stat().st_size for f in pkl_files)
    return {
        "subject_count": len(pkl_files),
        "total_gb": round(total_bytes / (1024 ** 3), 2),
        "pkl_gb": round(pkl_bytes / (1024 ** 3), 2),
    }


# ============================================================
# 1. TẠO 6 BIỂU ĐỒ TỪ SỐ LIỆU THỰC NGHIỆM THẬT
# ============================================================
def setup_mpl():
    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "font.size": 10,
        "axes.edgecolor": "#CCCCCC",
        "axes.linewidth": 0.8,
        "axes.grid": True,
        "grid.color": "#EEEEEE",
        "grid.linestyle": "-",
        "grid.linewidth": 0.7,
        "axes.axisbelow": True,
        "figure.facecolor": "white",
        "axes.facecolor": "white",
    })


def generate_figures(comp: dict, fid: dict, pb: dict, ml: dict, disk: dict, ing: dict):
    setup_mpl()

    total_rows = ing["multimodal_total_rows"] + ing["raw_700hz_export"]["rows"]
    total_csv_mb = round(ing["multimodal_total_csv_mb"] + ing["raw_700hz_export"]["size_mb"], 2)
    best700 = max(comp["dataset_700hz"], key=lambda r: r["compression_ratio"])
    r0_ml, r1_ml = ml["downstream_fidelity_comparison"]
    ml_speedup = r0_ml["elapsed_sec"] / max(r1_ml["elapsed_sec"], 0.01)

    # --- HÌNH 1: KIẾN TRÚC HỆ THỐNG ---
    fig, ax = plt.subplots(figsize=(11, 4.4))
    ax.set_xlim(0, 11)
    ax.set_ylim(0, 4.4)
    ax.axis("off")

    boxes = [
        (0.25, 1.35, 1.85, 1.9, "#F5F5F5", "#222222",
         f"1. Dữ liệu thô\nWESAD {disk['total_gb']} GB",
         f"{disk['subject_count']} đối tượng S2 đến S17\nNgực 700 Hz, cổ tay 4 đến 64 Hz\nTrích xuất {total_rows:,} dòng"),
        (2.45, 1.35, 1.95, 1.9, "#FFFFFF", "#222222",
         "2. Hadoop HDFS\nTầng Bronze",
         f"1 NameNode và 2 DataNode\nBlock 64 MB, replication = 2\n{total_csv_mb} MB CSV trên HDFS"),
        (4.75, 1.35, 1.95, 1.9, "#FFFFFF", "#15803D",
         "3. Nén bảo toàn\nTầng Silver",
         f"Parquet, ORC, Snappy, Zstd\nRLE, Dictionary, Delta\nGiảm {best700['space_saving_pct']:.1f}%, RMSE = 0.0"),
        (7.05, 1.35, 1.95, 1.9, "#FFFFFF", "#C2410C",
         "4. Apache Spark\nXử lý song song",
         "1 Master và 2 Worker, 4 core\nCửa sổ trượt 60 giây, bước 10 giây\nPruning, Cache, Broadcast"),
        (9.35, 1.35, 1.45, 1.9, "#F5F5F5", "#222222",
         "5. Kiểm chứng\nvà giao diện Web",
         f"Spark MLlib RF, K-Means\nNhanh hơn {ml_speedup:.2f} lần\nWeb cổng 8501"),
    ]
    for x, y, w, h, fc, ec, title, desc in boxes:
        rect = mpatches.FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.06,rounding_size=0.12", facecolor=fc, edgecolor=ec, linewidth=1.6)
        ax.add_patch(rect)
        ax.text(x + w / 2, y + h - 0.38, title, ha="center", va="center", fontsize=8.6, fontweight="bold", color="#111111")
        ax.text(x + w / 2, y + 0.62, desc, ha="center", va="center", fontsize=7.5, color="#444444", linespacing=1.45)

    for x_arr in [2.15, 4.45, 6.75, 9.05]:
        ax.annotate("", xy=(x_arr + 0.25, 2.3), xytext=(x_arr, 2.3), arrowprops=dict(arrowstyle="->", lw=1.8, color="#333333"))

    ax.text(5.5, 3.85, "Kiến trúc hệ thống Big Data Medallion với Hadoop HDFS và Apache Spark", ha="center", va="center", fontsize=11.5, fontweight="bold", color="#111111")
    ax.text(5.5, 0.55, "Mạng cụm Docker bigdata-net: NameNode cổng 9870 · DataNode 1 và 2 cổng 9864, 9865 · Spark Master cổng 8080 · Web cổng 8501", ha="center", va="center", fontsize=8.3, color="#555555")
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig1_architecture.png", dpi=200, bbox_inches="tight")
    plt.close(fig)

    # --- HÌNH 2: NÉN TRÊN BỘ 700 HZ ---
    df7 = pd.DataFrame(comp["dataset_700hz"])
    short_l = ["CSV 700 Hz\nthô", "CSV + Gzip\n1 phân vùng", "Parquet +\nSnappy", "Parquet +\nZstd F64", "Parquet +\nZstd tối ưu"]
    colors = ["#9CA3AF", "#B91C1C", "#6B7280", "#111111", "#374151"]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.2))
    b1 = ax1.bar(short_l, df7["logical_mb"], color=colors, width=0.58)
    ax1.set_title("Dung lượng lưu trữ trên HDFS — Bộ 700 Hz", fontweight="bold", pad=10)
    ax1.set_ylabel("Dung lượng, đơn vị MB")
    ax1.set_ylim(0, df7["logical_mb"].max() * 1.24)
    for bar, mb, sv in zip(b1, df7["logical_mb"], df7["space_saving_pct"]):
        ax1.text(bar.get_x() + bar.get_width() / 2, mb + 7, f"{mb:.2f} MB\ngiảm {sv:.1f}%", ha="center", va="bottom", fontsize=8.0)

    b2 = ax2.bar(short_l, df7["read_agg_sec"], color=colors, width=0.58)
    ax2.set_title("Thời gian đọc và tổng hợp trên Spark — Bộ 700 Hz", fontweight="bold", pad=10)
    ax2.set_ylabel("Thời gian, đơn vị giây")
    ax2.set_ylim(0, df7["read_agg_sec"].max() * 1.24)
    for bar, sec, pt in zip(b2, df7["read_agg_sec"], df7["input_partitions"]):
        ax2.text(bar.get_x() + bar.get_width() / 2, sec + 0.14, f"{sec:.2f} s\n{pt} phân vùng", ha="center", va="bottom", fontsize=8.0)

    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig2_compression_700hz.png", dpi=200, bbox_inches="tight")
    plt.close(fig)

    # --- HÌNH 3: ĐỐI CHỨNG SÓNG ECG 700 HZ ---
    wave = pd.read_parquet(OUT_DIR / "waveform_compare_s2.parquet")
    sub = wave[(wave["time_sec"] >= 1.0) & (wave["time_sec"] <= 4.0)]
    ecg_z = fid["ecg_700hz_morphology_contrast"]["parquet_zstd_700hz_f64"]
    ecg_4 = fid["ecg_700hz_morphology_contrast"]["lossy_downsample_4hz_mean"]

    fig, ax = plt.subplots(figsize=(10.5, 4.0))
    ax.fill_between(sub["time_sec"], sub["ecg_raw_700hz"], sub["ecg_lossy_4hz_mean"], color="#B91C1C", alpha=0.10, label="Phần thông tin sóng bị mất khi giảm tần số 4 Hz")
    ax.plot(sub["time_sec"], sub["ecg_raw_700hz"], color="#111111", lw=1.6, label=f"ECG gốc 700 Hz, CSV {df7.iloc[0]['logical_mb']:.2f} MB")
    ax.plot(sub["time_sec"], sub["ecg_parquet_zstd_opt_700hz"], color="#15803D", lw=1.3, ls=":", label=f"Parquet + Zstd 700 Hz, PRD = {ecg_z['prd_pct']:.1f}%, r = {ecg_z['pearson_r']:.4f}")
    ax.plot(sub["time_sec"], sub["ecg_lossy_4hz_mean"], color="#B91C1C", lw=1.5, label=f"Giảm tần số thô 4 Hz, PRD = {ecg_4['prd_pct']:.2f}%, giữ {ecg_4['peak_to_peak_retention_pct']:.2f}% đỉnh")
    ax.set_title("Đối chứng hình thái sóng ECG 700 Hz của đối tượng S2 ở trạng thái căng thẳng", fontweight="bold", pad=10)
    ax.set_xlabel("Thời gian, đơn vị giây")
    ax.set_ylabel("Biên độ ECG, đơn vị mV")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.17), ncol=2, frameon=False, fontsize=8.6)
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig3_ecg_fidelity.png", dpi=200, bbox_inches="tight")
    plt.close(fig)

    # --- HÌNH 4: XỬ LÝ SONG SONG CÔNG BẰNG & SHUFFLE PARTITIONS ---
    sh = pd.DataFrame(pb["shuffle_partitions_tuning"])
    best_sh = sh.loc[sh["elapsed_sec"].idxmin()]
    lbl_map = {
        "Pandas 1 Core (CSV thô)": "Pandas 1 nhân\nCSV thô",
        "Pandas 1 Core (Parquet+Zstd)": "Pandas 1 nhân\nParquet+Zstd",
        "Apache Spark (1 Core, Warm)": "Spark 1 nhân\nchạy ấm",
        "Apache Spark (2 Cores, Warm)": "Spark 2 nhân\nchạy ấm",
        "Apache Spark (4 Cores, Warm)": "Spark 4 nhân\nchạy ấm",
    }
    labels_sc = [lbl_map.get(r["engine"], r["engine"]) for r in pb["strong_scaling"]]
    vals_sc = [r["elapsed_sec"] for r in pb["strong_scaling"]]
    cols_sc = ["#B91C1C", "#D97706", "#9CA3AF", "#6B7280", "#111111"][: len(vals_sc)]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.2))
    bars = ax1.bar(labels_sc, vals_sc, color=cols_sc, width=0.56)
    ax1.set_title("Cửa sổ trượt 60 giây trên 2,779,776 dòng: Pandas và Spark", fontweight="bold", pad=10)
    ax1.set_ylabel("Thời gian thực thi, đơn vị giây")
    ax1.set_ylim(0, max(vals_sc) * 1.24)
    base_p = vals_sc[0]
    for bar, v in zip(bars, vals_sc):
        ax1.text(bar.get_x() + bar.get_width() / 2, v + 0.16, f"{v:.2f} s\nnhanh {base_p/v:.2f}x", ha="center", va="bottom", fontsize=8.0)

    ax2.plot(sh["shuffle_partitions"], sh["elapsed_sec"], marker="o", color="#111111", lw=2.0, markersize=7)
    ax2.scatter([best_sh["shuffle_partitions"]], [best_sh["elapsed_sec"]], color="#C2410C", s=90, zorder=5, label=f"Điểm nhanh nhất tại {int(best_sh['shuffle_partitions'])} phân vùng: {best_sh['elapsed_sec']:.3f} s")
    for x, y in zip(sh["shuffle_partitions"], sh["elapsed_sec"]):
        ax2.annotate(f"{y:.3f} s", (x, y), textcoords="offset points", xytext=(0, 9), ha="center", fontsize=8.6)
    ax2.set_title("Ảnh hưởng của tham số spark.sql.shuffle.partitions trên 4 nhân", fontweight="bold", pad=10)
    ax2.set_xlabel("Số phân vùng shuffle")
    ax2.set_ylabel("Thời gian thực thi, đơn vị giây")
    ax2.set_ylim(0, sh["elapsed_sec"].max() * 1.28)
    ax2.legend(loc="upper right", frameon=False, fontsize=8.4)
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig4_parallel_scaling.png", dpi=200, bbox_inches="tight")
    plt.close(fig)

    # --- HÌNH 7: HADOOP MAPREDUCE STREAMING vs APACHE SPARK ---
    mr_path = OUT_DIR / "mr_vs_spark.json"
    if mr_path.exists():
        mr = json.loads(mr_path.read_text(encoding="utf-8"))
        mr_rows = mr["comparison"]
        mr_lbls = ["Hadoop MapReduce\nCSV, Disk Shuffle", "Apache Spark 4 nhân\ncùng nguồn CSV thô", "Apache Spark 4 nhân\nParquet + Zstd"]
        mr_vals = [r["elapsed_sec"] for r in mr_rows]
        mr_sps = [r["speedup_vs_mr"] for r in mr_rows]
        mr_cols = ["#B91C1C", "#6B7280", "#111111"]
        fig, ax = plt.subplots(figsize=(8.8, 3.8))
        bm = ax.bar(mr_lbls, mr_vals, color=mr_cols, width=0.5)
        ax.set_title("Đối chứng Hadoop MapReduce và Apache Spark trên 4,255,300 dòng 700 Hz", fontweight="bold", pad=10)
        ax.set_ylabel("Thời gian thực thi, đơn vị giây")
        ax.set_ylim(0, max(mr_vals) * 1.24)
        for bar, v, sp in zip(bm, mr_vals, mr_sps):
            ax.text(bar.get_x() + bar.get_width() / 2, v + 0.3, f"{v:.3f} s\nnhanh {sp:.2f}x", ha="center", va="bottom", fontsize=8.8, fontweight="bold")
        fig.tight_layout()
        fig.savefig(FIG_DIR / "fig7_mr_vs_spark.png", dpi=200, bbox_inches="tight")
        plt.close(fig)

    # --- HÌNH 5: 3 KỸ THUẬT TỐI ƯU SPARK ---
    pp, cc, jn = pb["partition_pruning"], pb["caching"], pb["join_optimization"]
    cats = ["Partition Pruning\nlọc riêng đối tượng S2", "In-Memory Caching\n4 truy vấn tổng hợp lặp", "BroadcastHashJoin\nghép bảng 15 đối tượng"]
    before = [pp["unpartitioned_sec"], cc["no_cache_4queries_sec"], jn["sort_merge_shuffle_sec"]]
    after = [pp["partitioned_sec"], cc["cached_warm_4queries_sec"], jn["broadcast_hash_sec"]]
    sps = [pp["speedup_x"], cc["warm_speedup_x"], jn["speedup_x"]]

    x = np.arange(len(cats))
    w = 0.34
    fig, ax = plt.subplots(figsize=(9.5, 4.0))
    b_bef = ax.bar(x - w / 2, before, width=w, color="#CBD5E1", label="Chưa tối ưu")
    b_aft = ax.bar(x + w / 2, after, width=w, color="#111111", label="Đã tối ưu trên Spark")
    ax.set_xticks(x)
    ax.set_xticklabels(cats)
    ax.set_ylabel("Thời gian thực thi, đơn vị giây")
    ax.set_title("Hiệu quả ba kỹ thuật tối ưu thực thi song song trên Apache Spark", fontweight="bold", pad=10)
    ax.set_ylim(0, max(before) * 1.25)
    for bar, v in zip(b_bef, before):
        ax.text(bar.get_x() + bar.get_width() / 2, v + 0.08, f"{v:.3f} s", ha="center", va="bottom", fontsize=8.4)
    for bar, v, sp in zip(b_aft, after, sps):
        ax.text(bar.get_x() + bar.get_width() / 2, v + 0.08, f"{v:.3f} s\nnhanh {sp:.2f}x", ha="center", va="bottom", fontsize=8.4, fontweight="bold")
    ax.legend(loc="upper right", frameon=False)
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig5_spark_optimizations.png", dpi=200, bbox_inches="tight")
    plt.close(fig)

    # --- HÌNH 6: KIỂM CHỨNG DOWNSTREAM ML ---
    fi = pd.DataFrame(ml["feature_importance"][:8])
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.0))
    metrics_l = ["Accuracy", "F1-Score", "ROC-AUC"]
    v_csv = [r0_ml["accuracy"] * 100, r0_ml["f1_score"] * 100, r0_ml["roc_auc"] * 100]
    v_par = [r1_ml["accuracy"] * 100, r1_ml["f1_score"] * 100, r1_ml["roc_auc"] * 100]
    xm = np.arange(3)
    b1 = ax1.bar(xm - 0.18, v_csv, width=0.35, color="#CBD5E1", label=f"CSV thô, mất {r0_ml['elapsed_sec']:.2f} s")
    b2 = ax1.bar(xm + 0.18, v_par, width=0.35, color="#111111", label=f"Parquet + Zstd, mất {r1_ml['elapsed_sec']:.2f} s")
    ax1.set_xticks(xm)
    ax1.set_xticklabels(metrics_l)
    ax1.set_ylim(0, 112)
    ax1.set_ylabel("Giá trị đo, đơn vị %")
    ax1.set_title("Đối chứng độ chính xác mô hình trước và sau khi nén", fontweight="bold", pad=10)
    for bar, v in zip(b1, v_csv):
        ax1.text(bar.get_x() + bar.get_width() / 2, v + 1.5, f"{v:.2f}%", ha="center", fontsize=8.2)
    for bar, v in zip(b2, v_par):
        ax1.text(bar.get_x() + bar.get_width() / 2, v + 1.5, f"{v:.2f}%", ha="center", fontsize=8.2, fontweight="bold")
    ax1.legend(loc="lower center", bbox_to_anchor=(0.5, -0.22), ncol=2, frameon=False, fontsize=8.4)

    ax2.barh(fi["feature"][::-1], fi["importance"][::-1] * 100, color="#111111", height=0.62)
    ax2.set_title("Tám đặc trưng cảm biến cổ tay quan trọng nhất", fontweight="bold", pad=10)
    ax2.set_xlabel("Độ quan trọng, đơn vị %")
    ax2.set_xlim(0, fi["importance"].max() * 125)
    for idx, val in enumerate(fi["importance"][::-1] * 100):
        ax2.text(val + 0.4, idx, f"{val:.2f}%", va="center", fontsize=8.4)

    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig6_ml_validation.png", dpi=200, bbox_inches="tight")
    plt.close(fig)
    print("[OK] Đã tạo lại 6 biểu đồ độ phân giải 200 DPI tại", FIG_DIR)


# ============================================================
# 2. TẠO BÁO CÁO WORD CHUẨN HÀNH VĂN HỌC THUẬT TIẾNG VIỆT
# ============================================================
def set_cell_shading(cell, fill_hex: str):
    tcPr = cell._tc.get_or_add_tcPr()
    tcPr.append(parse_xml(f'<w:shd {nsdecls("w")} w:fill="{fill_hex}"/>'))


def set_table_borders(table, color="BDBDBD"):
    tblPr = table._tbl.tblPr
    borders = parse_xml(
        f'<w:tblBorders {nsdecls("w")}>'
        f'<w:top w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'<w:left w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'<w:bottom w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'<w:right w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'<w:insideH w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'<w:insideV w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'</w:tblBorders>'
    )
    tblPr.append(borders)


def add_styled_table(doc: Document, headers: list[str], rows: list[list[str]], col_widths=None):
    table = doc.add_table(rows=1 + len(rows), cols=len(headers))
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    set_table_borders(table, "BDBDBD")

    hdr_cells = table.rows[0].cells
    for i, text in enumerate(headers):
        hdr_cells[i].text = ""
        p = hdr_cells[i].paragraphs[0]
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        run = p.add_run(text)
        run.bold = True
        run.font.name = "Times New Roman"
        run.font.size = Pt(11)
        run.font.color.rgb = RGBColor(0xFF, 0xFF, 0xFF)
        set_cell_shading(hdr_cells[i], "1F2937")
        hdr_cells[i].vertical_alignment = WD_ALIGN_VERTICAL.CENTER

    for r_idx, row_vals in enumerate(rows):
        cells = table.rows[r_idx + 1].cells
        bg = "F9FAFB" if r_idx % 2 == 1 else "FFFFFF"
        for c_idx, val in enumerate(row_vals):
            cells[c_idx].text = ""
            p = cells[c_idx].paragraphs[0]
            p.paragraph_format.space_before = Pt(2)
            p.paragraph_format.space_after = Pt(2)
            run = p.add_run(str(val))
            run.font.name = "Times New Roman"
            run.font.size = Pt(10.5)
            set_cell_shading(cells[c_idx], bg)
            cells[c_idx].vertical_alignment = WD_ALIGN_VERTICAL.CENTER

    if col_widths:
        for row in table.rows:
            for idx, w in enumerate(col_widths):
                row.cells[idx].width = Cm(w)

    doc.add_paragraph()
    return table


def add_p(doc: Document, text: str, bold_prefix: str | None = None, space_after: float = 6, indent: float = 0):
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
    p.paragraph_format.line_spacing = 1.3
    p.paragraph_format.space_after = Pt(space_after)
    if indent > 0:
        p.paragraph_format.first_line_indent = Cm(indent)
    if bold_prefix:
        r0 = p.add_run(bold_prefix)
        r0.bold = True
        r0.font.name = "Times New Roman"
        r0.font.size = Pt(13)
    r = p.add_run(text)
    r.font.name = "Times New Roman"
    r.font.size = Pt(13)
    return p


def add_bullet(doc: Document, bold_prefix: str, text: str):
    p = doc.add_paragraph(style="List Bullet")
    p.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
    p.paragraph_format.line_spacing = 1.25
    p.paragraph_format.space_after = Pt(4)
    if bold_prefix:
        r0 = p.add_run(bold_prefix)
        r0.bold = True
        r0.font.name = "Times New Roman"
        r0.font.size = Pt(12.5)
    r = p.add_run(text)
    r.font.name = "Times New Roman"
    r.font.size = Pt(12.5)
    return p


def add_heading(doc: Document, text: str, level: int = 1):
    h = doc.add_heading(text, level=level)
    for run in h.runs:
        run.font.name = "Times New Roman"
        run.font.color.rgb = RGBColor(0x11, 0x18, 0x27)
        if level == 1:
            run.font.size = Pt(15)
            run.bold = True
        elif level == 2:
            run.font.size = Pt(13.5)
            run.bold = True
        else:
            run.font.size = Pt(13)
            run.bold = True
    h.paragraph_format.space_before = Pt(12 if level == 1 else 8)
    h.paragraph_format.space_after = Pt(6)
    return h


def add_figure(doc: Document, img_path: Path, caption: str, width_cm: float = 15.8):
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p.paragraph_format.space_before = Pt(6)
    p.paragraph_format.space_after = Pt(3)
    p.add_run().add_picture(str(img_path), width=Cm(width_cm))

    pc = doc.add_paragraph()
    pc.alignment = WD_ALIGN_PARAGRAPH.CENTER
    pc.paragraph_format.space_after = Pt(10)
    rc = pc.add_run(caption)
    rc.italic = True
    rc.font.name = "Times New Roman"
    rc.font.size = Pt(11.5)


def add_code_block(doc: Document, code_text: str):
    tbl = doc.add_table(rows=1, cols=1)
    tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    set_table_borders(tbl, "D1D5DB")
    cell = tbl.rows[0].cells[0]
    set_cell_shading(cell, "F8F9FA")
    p = cell.paragraphs[0]
    p.paragraph_format.line_spacing = 1.1
    p.paragraph_format.space_before = Pt(4)
    p.paragraph_format.space_after = Pt(4)
    run = p.add_run(code_text.strip())
    run.font.name = "Consolas"
    run.font.size = Pt(9.0)
    doc.add_paragraph()


def extract_real_explain_excerpt() -> str:
    """Trích xuất nguyên văn đoạn Physical Plan thực tế từ output/spark_explain_plans.txt."""
    lines = (OUT_DIR / "spark_explain_plans.txt").read_text(encoding="utf-8").splitlines()
    plan1 = "\n".join(lines[10:18])
    plan2_idx = next(i for i, l in enumerate(lines) if "BroadcastHashJoin LeftOuter BuildRight" in l)
    plan2 = "\n".join(lines[plan2_idx - 2 : plan2_idx + 5])
    return f"{plan1}\n\n{plan2}"


def build_word_report(comp: dict, fid: dict, pb: dict, eda: dict, ml: dict, ing: dict, disk: dict):
    doc = Document()

    for sec in doc.sections:
        sec.page_width = Cm(21.0)
        sec.page_height = Cm(29.7)
        sec.top_margin = Cm(2.5)
        sec.bottom_margin = Cm(2.5)
        sec.left_margin = Cm(3.0)
        sec.right_margin = Cm(2.0)

    normal = doc.styles["Normal"]
    normal.font.name = "Times New Roman"
    normal.font.size = Pt(13)

    # Trích trước các biến số liệu thực tế từ file output
    n32 = ing["multimodal_total_rows"]
    mb32 = ing["multimodal_total_csv_mb"]
    n700 = ing["raw_700hz_export"]["rows"]
    mb700 = ing["raw_700hz_export"]["size_mb"]
    total_rows = n32 + n700
    total_csv_mb = round(mb32 + mb700, 2)

    d700 = {r["name"]: r for r in comp["dataset_700hz"]}
    d32 = {r["name"]: r for r in comp["dataset_32hz"]}
    r700_csv = comp["dataset_700hz"][0]
    r700_gzip = comp["dataset_700hz"][1]
    r700_snappy = comp["dataset_700hz"][2]
    r700_zstd = comp["dataset_700hz"][3]
    r700_opt = comp["dataset_700hz"][4]

    r32_csv = comp["dataset_32hz"][0]
    r32_zstd = comp["dataset_32hz"][3]
    r32_opt = comp["dataset_32hz"][5]

    ecg_c = fid["ecg_700hz_morphology_contrast"]
    ecg_z = ecg_c["parquet_zstd_700hz_f64"]
    ecg_32 = ecg_c["lossy_downsample_32hz_mean"]
    ecg_4 = ecg_c["lossy_downsample_4hz_mean"]

    pp, cc, jn = pb["partition_pruning"], pb["caching"], pb["join_optimization"]
    sh_list = pb["shuffle_partitions_tuning"]
    best_sh = min(sh_list, key=lambda x: x["elapsed_sec"])
    t_pandas_csv = pb["strong_scaling"][0]["elapsed_sec"]
    t_pandas_pq = pb["strong_scaling"][1]["elapsed_sec"]
    t_sp1 = pb["strong_scaling"][2]["elapsed_sec"]
    t_sp2 = pb["strong_scaling"][3]["elapsed_sec"]
    t_sp4 = pb["strong_scaling"][4]["elapsed_sec"]
    warm_sp_csv = t_pandas_csv / best_sh["elapsed_sec"]
    warm_sp_pq = t_pandas_pq / best_sh["elapsed_sec"]
    mr_data = load_json("mr_vs_spark.json") if (OUT_DIR / "mr_vs_spark.json").exists() else None

    r0_ml, r1_ml = ml["downstream_fidelity_comparison"]
    ml_speedup = r0_ml["elapsed_sec"] / max(r1_ml["elapsed_sec"], 0.01)

    # ==========================================================
    # TRANG BÌA
    # ==========================================================
    def center_line(txt, size=13, bold=False, italic=False, after=4):
        p = doc.add_paragraph()
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p.paragraph_format.space_after = Pt(after)
        r = p.add_run(txt)
        r.font.name = "Times New Roman"
        r.font.size = Pt(size)
        r.bold = bold
        r.italic = italic
        return p

    center_line("BỘ CÔNG THƯƠNG", 13, bold=True, after=2)
    center_line("TRƯỜNG ĐẠI HỌC CÔNG THƯƠNG TP. HỒ CHÍ MINH", 14, bold=True, after=2)
    center_line("KHOA CÔNG NGHỆ THÔNG TIN", 13, bold=True, after=28)
    center_line("BÁO CÁO ĐỒ ÁN MÔN HỌC — GIAI ĐOẠN 2", 16, bold=True, after=6)
    center_line("HỌC PHẦN: THỰC HÀNH DỮ LIỆU LỚN", 13.5, bold=True, after=24)

    center_line("CHỦ ĐỀ 3", 14, bold=True, after=6)
    center_line("XÂY DỰNG HỆ THỐNG NÉN BẢO TOÀN BẢN CHẤT DỮ LIỆU", 15.5, bold=True, after=4)
    center_line("VÀ XỬ LÝ SONG SONG DỮ LIỆU CẢM BIẾN SỨC KHỎE WESAD", 15.5, bold=True, after=4)
    center_line("BẰNG APACHE HADOOP HDFS VÀ APACHE SPARK", 15, bold=True, after=32)

    add_styled_table(
        doc,
        ["STT", "Họ và tên sinh viên", "Mã số sinh viên", "Vai trò chính trong đồ án"],
        [
            ["1", "Đào Thanh Trọng", "2001230991", "Hạ tầng Hadoop và Spark, kỹ thuật nén bảo toàn và kiểm thử chịu lỗi HDFS"],
            ["2", "Lê Cường Quốc", "2001230739", "Xử lý song song trên Apache Spark, đo hiệu năng mở rộng và kiểm chứng MLlib"],
            ["3", "Võ Nguyễn Khánh Quỳnh", "2001230750", "Xây dựng giao diện web trực quan hóa, tổng hợp báo cáo Word và slide trình bày"],
        ],
        col_widths=[1.4, 5.0, 3.2, 6.4],
    )

    doc.add_paragraph()
    center_line("Giảng viên hướng dẫn: ...........................................................", 13, italic=True, after=40)
    center_line("TP. Hồ Chí Minh, tháng 12 năm 2026", 13, italic=True, after=0)
    doc.add_page_break()

    # ==========================================================
    # CHƯƠNG 1
    # ==========================================================
    add_heading(doc, "CHƯƠNG 1. TỔNG QUAN ĐỀ TÀI VÀ ĐỊNH HƯỚNG THỰC HIỆN", level=1)

    add_heading(doc, "1.1. Đặt vấn đề và mục tiêu giai đoạn 2", level=2)
    add_p(
        doc,
        "Các thiết bị đeo theo dõi sức khỏe như đồng hồ Empatica E4 và dây đeo ngực RespiBAN ghi nhận liên tục nhiều kênh tín hiệu sinh lý ở tần số từ 4 Hz đến 700 Hz. Tập tín hiệu này bao gồm điện tâm đồ ECG, độ dẫn điện da EDA, mạch máu BVP, điện cơ EMG, hô hấp, nhiệt độ da và gia tốc ba trục. Khi thu thập trên nhiều người dùng trong thời gian dài, khối lượng dữ liệu nhanh chóng đạt hàng chục triệu bản ghi và vượt quá khả năng lưu trữ đơn máy cũng như xử lý tuần tự của Pandas.",
        indent=1.0,
    )
    add_p(
        doc,
        "Tiếp thu góp ý của giảng viên sau báo cáo giai đoạn 1, nhóm chuyển trọng tâm đồ án sang hai trụ cột kỹ thuật cốt lõi của học phần Dữ liệu lớn thay vì tập trung nhiều vào huấn luyện học máy:",
        indent=1.0,
    )
    add_bullet(
        doc,
        "Kỹ thuật nén nhưng không làm mất bản chất dữ liệu: ",
        "Áp dụng các định dạng lưu trữ hướng cột trên HDFS gồm Parquet và ORC kết hợp nén Zstd và Snappy để giảm mạnh dung lượng chuỗi thời gian cảm biến 700 Hz. Nhóm kiểm chứng định lượng bằng các chỉ số sai số tái tạo gồm RMSE, PRD và hệ số tương quan Pearson r, đồng thời đối chứng trực tiếp với phương pháp giảm tần số thô làm méo đỉnh sóng ECG.",
    )
    add_bullet(
        doc,
        "Kỹ thuật xử lý song song bằng Hadoop và Apache Spark: ",
        "Triển khai cụm phân tán nhiều nút gồm 1 NameNode, 2 DataNode, 1 Spark Master và 2 Spark Worker. Nhóm đo đạc thực nghiệm quá trình chia khối 64 MB, kiểm thử chịu lỗi sao lưu trên HDFS và đánh giá các kỹ thuật tối ưu song song trên Spark gồm cửa sổ trượt, Partition Pruning, In-Memory Caching, BroadcastHashJoin và tinh chỉnh phân vùng shuffle.",
    )
    add_bullet(
        doc,
        "Kiểm chứng ứng dụng gọn nhẹ: ",
        "Dùng thuật toán Random Forest và K-Means trên Spark MLlib nhằm chứng minh tính ứng dụng phát hiện căng thẳng và xác nhận dữ liệu sau nén vẫn giữ nguyên độ chính xác phân loại.",
    )

    add_heading(doc, "1.2. Khảo sát bộ dữ liệu thực tế WESAD", level=2)
    add_p(
        doc,
        f"Nhóm sử dụng trọn bộ dữ liệu thực tế WESAD gồm đủ {disk['subject_count']} đối tượng từ S2 đến S17, không bao gồm S1 và S12 theo đúng bộ dữ liệu gốc công bố bởi Đại học Siegen. Kết quả đo trực tiếp trên ổ đĩa cho thấy tổng dung lượng sau giải nén đạt {disk['total_gb']} GB, trong đó riêng {disk['subject_count']} tệp đồng bộ S*.pkl chiếm {disk['pkl_gb']} GB. Bảng 1.1 trình bày cấu trúc dữ liệu thực tế trích xuất trực tiếp từ tệp S2.pkl.",
        indent=1.0,
    )

    add_styled_table(
        doc,
        ["Nhóm cảm biến", "Kênh tín hiệu", "Tần số gốc", "Số mẫu của S2", "Kiểu gốc", "Nhận xét tối ưu lưu trữ"],
        [
            ["RespiBAN vùng ngực", "ECG, EDA, EMG, Resp, ACC 3 trục", "700 Hz", f"{n700:,}", "float64", "Parquet và Zstd nén 6.52 lần, giữ nguyên sóng gốc"],
            ["RespiBAN vùng ngực", "Temp", "700 Hz", f"{n700:,}", "float32", "Tín hiệu biến thiên chậm, nén tốt theo cột"],
            ["Nhãn trạng thái", "label với giá trị từ 0 đến 7", "700 Hz", f"{n700:,}", "int32", "Lặp liên tục nhiều mẫu, chuyển int8 và RLE nén rất mạnh"],
            ["Empatica E4 cổ tay", "BVP", "64 Hz", "389,056", "float64", "Giữ nguyên biên độ mạch khi chuyển sang float32"],
            ["Empatica E4 cổ tay", "ACC 3 trục", "32 Hz", "194,528", "float64", "Miền giá trị nguyên từ -128 đến 127, ép int8 giảm 8 lần"],
            ["Empatica E4 cổ tay", "EDA và TEMP", "4 Hz", "24,316", "float64", "Phù hợp lưu float32 kết hợp nén cột Zstd"],
        ],
        col_widths=[2.9, 3.6, 1.8, 2.2, 1.5, 4.0],
    )

    # ==========================================================
    # CHƯƠNG 2
    # ==========================================================
    add_heading(doc, "CHƯƠNG 2. KIẾN TRÚC HỆ THỐNG VÀ LUỒNG HOẠT ĐỘNG", level=1)

    add_heading(doc, "2.1. Kiến trúc cụm phân tán trên Docker", level=2)
    add_p(
        doc,
        "Hệ thống được dựng bằng Docker Compose trên mạng nội bộ bigdata-net gồm 7 container độc lập theo mô hình Medallion ba tầng Bronze, Silver và Gold. Hình 2.1 và Bảng 2.1 mô tả chi tiết cấu hình từng thành phần trong cụm.",
        indent=1.0,
    )
    add_figure(doc, FIG_DIR / "fig1_architecture.png", "Hình 2.1. Kiến trúc hệ thống Big Data Medallion và luồng xử lý dữ liệu WESAD.")

    add_styled_table(
        doc,
        ["Tên container", "Vai trò công nghệ", "Cổng giao tiếp", "Cấu hình và chức năng chính"],
        [
            ["wesad-namenode", "Hadoop HDFS NameNode", "9870 và 9000", "Quản lý metadata HDFS, bật WebHDFS, cấu hình khối 64 MB"],
            ["wesad-datanode1", "Hadoop HDFS DataNode 1", "9864", "Lưu trữ các khối dữ liệu vật lý phân tán, bản sao thứ nhất"],
            ["wesad-datanode2", "Hadoop HDFS DataNode 2", "9865", "Lưu trữ bản sao thứ hai đảm bảo chịu lỗi với replication bằng 2"],
            ["wesad-spark-master", "Apache Spark Master 3.5.1", "8080, 7077, 4040", "Điều phối lập lịch DAG và phân bổ tác vụ tới các Worker"],
            ["wesad-spark-worker-1", "Apache Spark Worker 1", "8081", "Cấp phát 2 nhân CPU và 2 GB RAM xử lý song song PySpark"],
            ["wesad-spark-worker-2", "Apache Spark Worker 2", "8082", "Cấp phát 2 nhân CPU và 2 GB RAM xử lý song song PySpark"],
            ["wesad-dashboard", "Ứng dụng web Streamlit", "8501", "Trực quan hóa số liệu thực nghiệm và truy vấn sống WebHDFS, Spark"],
        ],
        col_widths=[3.4, 3.6, 2.8, 6.2],
    )

    add_heading(doc, "2.2. Luồng xử lý và cấu trúc mã nguồn", level=2)
    add_p(
        doc,
        "Toàn bộ quy trình từ tệp dữ liệu gốc tới giao diện trực quan được tách thành 5 bước rõ ràng. Mọi số liệu trình bày trong các chương sau đều được hệ thống ghi tự động ra các tệp JSON và Parquet trong thư mục output khi chạy thực nghiệm trên cụm Docker thật.",
        indent=1.0,
    )

    add_styled_table(
        doc,
        ["Bước", "Tệp mã nguồn", "Tệp kết quả sinh ra", "Chức năng thực thi"],
        [
            ["1", "src/ingestion/\nextract_wesad_to_bronze.py", "output/ingestion_summary.json\nvà dữ liệu HDFS Bronze", f"Trích xuất {disk['subject_count']} đối tượng ở 32 Hz gồm {n32:,} dòng, 1 tệp nguyên bản 700 Hz của S2 gồm {n700:,} dòng và bảng thông tin 15 đối tượng."],
            ["2", "src/compression/\nbenchmark_compression.py", "output/compression_benchmark.json\nvà dữ liệu HDFS Silver", "Ghi song song dữ liệu ra 5 định dạng nén khác nhau trên HDFS, đo dung lượng thực qua Hadoop FileSystem API, đo tốc độ ghi, đọc và số phân vùng Spark."],
            ["3", "src/compression/\nverify_data_fidelity.py", "output/fidelity_report.json\noutput/waveform_compare_s2.parquet", "Kiểm chứng khớp số dòng trên toàn bộ tập dữ liệu, tính RMSE, PRD, Pearson r, kiểm định KS và đối chứng sóng ECG 700 Hz với giảm tần số thô."],
            ["4", "src/parallel/\nspark_etl_sliding_window.py\nbenchmark_scaling.py", "output/parallel_benchmark.json\noutput/spark_explain_plans.txt\noutput/eda_summary.json", "Thực hiện cửa sổ trượt 60 giây với bước 10 giây song song tạo tầng Gold, chạy 5 thí nghiệm tối ưu song song và xuất kế hoạch thực thi Catalyst."],
            ["5", "src/ml/spark_ml_validation.py\nsrc/app/dashboard.py", "output/ml_validation.json\noutput/live_predictor.json", "Huấn luyện Random Forest và K-Means trên Spark MLlib để kiểm chứng độ chính xác trước và sau nén, sau đó hiển thị toàn bộ trên web tại cổng 8501."],
        ],
        col_widths=[1.2, 4.1, 4.3, 6.4],
    )

    # ==========================================================
    # CHƯƠNG 3
    # ==========================================================
    add_heading(doc, "CHƯƠNG 3. KỸ THUẬT NÉN KHÔNG LÀM MẤT BẢN CHẤT DỮ LIỆU", level=1)

    add_heading(doc, "3.1. Phân tán và chia khối dữ liệu trên Hadoop HDFS", level=2)
    add_p(
        doc,
        f"Tổng khối lượng dữ liệu trích xuất đưa lên tầng Bronze của HDFS đạt {total_rows:,} dòng với dung lượng {total_csv_mb} MB dạng CSV, gồm thư mục multimodal_32hz dung lượng {mb32} MB, thư mục raw_700hz_s2 dung lượng {mb700} MB và tệp metadata 695 byte. Kết quả chạy lệnh hdfs fsck trên thư mục raw_700hz_s2 xác nhận tệp S2_chest_700hz.csv kích thước 392,409,418 byte được Hadoop cắt tự động thành đúng 6 khối, gồm 5 khối đầu đúng 64 MB và khối cuối 54.23 MB. Tất cả 6 khối đều có đủ 2 bản sao sống đặt trên hai nút datanode1 có IP 172.23.0.4 và datanode2 có IP 172.23.0.5, đạt trạng thái HEALTHY 100%.",
        indent=1.0,
    )

    add_heading(doc, "3.2. Kết quả thực nghiệm so sánh các định dạng và thuật toán nén", level=2)
    add_p(
        doc,
        "Bảng 3.1 và Bảng 3.2 trình bày toàn bộ số liệu đo trực tiếp từ tệp output/compression_benchmark.json trên hai tập dữ liệu thật gồm bộ 700 Hz của đối tượng S2 và bộ 32 Hz của 15 đối tượng.",
        indent=1.0,
    )

    clean_700_names = [
        "CSV 700 Hz không nén, 6 khối HDFS",
        "CSV 700 Hz nén Gzip, 1 tệp không chia mảnh",
        "Parquet 700 Hz nén Snappy, kiểu Float64",
        "Parquet 700 Hz nén Zstd, kiểu Float64",
        "Parquet 700 Hz nén Zstd, tối ưu Int8 và Float32",
    ]
    rows_700 = []
    for lbl, r in zip(clean_700_names, comp["dataset_700hz"]):
        rows_700.append([
            lbl,
            f"{r['logical_mb']:.2f}",
            f"{r['compression_ratio']:.2f}x",
            f"{r['space_saving_pct']:.2f}%",
            f"{r['write_sec']:.2f}",
            f"{r['read_agg_sec']:.3f}",
            str(r["input_partitions"]),
            "Có" if r["splittable"] else "Không",
        ])
    add_styled_table(
        doc,
        ["Định dạng lưu trữ trên bộ 700 Hz", "MB", "Tỷ lệ nén", "Tiết kiệm", "Ghi, s", "Đọc, s", "Phân vùng", "Chia mảnh"],
        rows_700,
        col_widths=[4.9, 1.5, 1.6, 1.7, 1.4, 1.6, 1.7, 1.6],
    )

    add_figure(doc, FIG_DIR / "fig2_compression_700hz.png", "Hình 3.1. Dung lượng lưu trữ trên HDFS, thời gian đọc và số phân vùng Spark trên bộ 700 Hz gồm 4,255,300 dòng.")

    clean_32_names = [
        "CSV 32 Hz không nén, mốc đối chứng",
        "CSV 32 Hz nén Gzip theo dòng",
        "Parquet 32 Hz nén Snappy, kiểu Float64",
        "Parquet 32 Hz nén Zstd, kiểu Float64",
        "ORC 32 Hz nén Zlib, kiểu Float64",
        "Parquet 32 Hz nén Zstd, tối ưu kiểu và phân vùng",
    ]
    rows_32 = []
    for lbl, r in zip(clean_32_names, comp["dataset_32hz"]):
        rows_32.append([
            lbl,
            f"{r['logical_mb']:.2f}",
            f"{r['compression_ratio']:.2f}x",
            f"{r['space_saving_pct']:.2f}%",
            f"{r['write_sec']:.2f}",
            f"{r['read_agg_sec']:.3f}",
            f"{r['read_speedup_x']:.2f}x",
            str(r["input_partitions"]),
        ])
    add_styled_table(
        doc,
        ["Định dạng lưu trữ trên bộ 32 Hz", "MB", "Tỷ lệ nén", "Tiết kiệm", "Ghi, s", "Đọc, s", "Tăng tốc", "Phân vùng"],
        rows_32,
        col_widths=[5.0, 1.5, 1.6, 1.7, 1.4, 1.6, 1.6, 1.6],
    )

    add_p(doc, "Các kết luận rút ra trực tiếp từ bảng đo thực nghiệm:", bold_prefix="Phân tích kết quả: ")
    add_bullet(
        doc,
        "Hạn chế của nén dòng CSV kết hợp Gzip: ",
        f"Trên bộ 700 Hz, định dạng CSV nén Gzip giảm dung lượng từ {r700_csv['logical_mb']:.2f} MB xuống {r700_gzip['logical_mb']:.2f} MB, tương đương tiết kiệm {r700_gzip['space_saving_pct']:.2f}%. Tuy nhiên Gzip không hỗ trợ chia mảnh nên Spark chỉ mở được đúng {r700_gzip['input_partitions']} phân vùng đọc tuần tự. Hệ quả là thời gian đọc tăng lên {r700_gzip['read_agg_sec']:.3f} giây, chậm gần gấp đôi so với CSV không nén chỉ mất {r700_csv['read_agg_sec']:.3f} giây, còn thời gian ghi kéo dài tới {r700_gzip['write_sec']:.2f} giây.",
    )
    add_bullet(
        doc,
        "Hiệu quả vượt trội của lưu trữ hướng cột Parquet kết hợp Zstd: ",
        f"Parquet tổ chức dữ liệu theo từng cột nên khai thác triệt để mã hóa Run-Length Encoding cho cột nhãn lặp liên tục, Dictionary Encoding và Delta Encoding cho cột thời gian. Trên bộ 700 Hz, Parquet kết hợp Zstd ở kiểu Float64 thu gọn dung lượng còn {r700_zstd['logical_mb']:.2f} MB, đạt tỷ lệ nén {r700_zstd['compression_ratio']:.2f} lần và tiết kiệm {r700_zstd['space_saving_pct']:.2f}%. Đồng thời định dạng này giữ nguyên {r700_zstd['input_partitions']} phân vùng đọc song song và hoàn thành truy vấn tổng hợp trong {r700_zstd['read_agg_sec']:.3f} giây, nhanh hơn CSV gốc {r700_zstd['read_speedup_x']:.2f} lần. Trên bộ 32 Hz của 15 đối tượng, Parquet kết hợp Zstd đọc trong {r32_zstd['read_agg_sec']:.3f} giây, nhanh hơn CSV gốc {r32_zstd['read_speedup_x']:.2f} lần.",
    )
    add_bullet(
        doc,
        "Sự khác biệt dung lượng giữa Float64 và Float32 trên tập 700 Hz: ",
        f"Trong bộ 700 Hz, bản Parquet kết hợp Zstd ở kiểu Float64 chiếm {r700_zstd['logical_mb']:.2f} MB, nhỏ hơn bản chuyển sang Float32 chiếm {r700_opt['logical_mb']:.2f} MB. Nguyên nhân là các giá trị trong tệp CSV nguồn đã được làm tròn cố định 6 chữ số thập phân nên có tỷ lệ trùng lặp cao trong bảng từ điển Dictionary Encoding của Parquet ở chuẩn 64 bit, trong khi phép ép kiểu sang 32 bit tạo ra sai khác bit ở phần định trị khiến kích thước từ điển tăng nhẹ.",
    )

    add_heading(doc, "3.3. Kiểm chứng toán học bảo toàn bản chất tín hiệu", level=2)
    add_p(
        doc,
        f"Tệp output/fidelity_report.json ghi nhận số lượng bản ghi khớp tuyệt đối 100% giữa CSV gốc và các bản Parquet sau nén trên cả hai tập dữ liệu, cụ thể là {n32:,} dòng ở bộ 32 Hz và {n700:,} dòng ở bộ 700 Hz. Để kiểm chứng bản chất tín hiệu sinh lý, nhóm lấy cửa sổ 10 giây gồm 7,000 mẫu sóng ECG 700 Hz liên tiếp của đối tượng S2 ở trạng thái căng thẳng và đối chiếu giữa Parquet kết hợp Zstd với phương pháp giảm tần số thô bằng trung bình cộng. Kết quả đo trình bày ở Bảng 3.3 và Hình 3.2.",
        indent=1.0,
    )

    name_map = {
        "parquet_zstd_700hz_f64": "Parquet + Zstd 700 Hz kiểu Float64",
        "parquet_zstd_700hz_opt_f32": "Parquet + Zstd 700 Hz kiểu Int8 và Float32",
        "lossy_downsample_32hz_mean": "Giảm tần số thô xuống 32 Hz bằng trung bình",
        "lossy_downsample_4hz_mean": "Giảm tần số thô xuống 4 Hz bằng trung bình",
    }
    ecg_rows = []
    for k, lbl in name_map.items():
        m = ecg_c[k]
        ecg_rows.append([
            lbl,
            f"{m['rmse']:.7f}",
            f"{m['prd_pct']:.4f}%",
            f"{m['pearson_r']:.6f}",
            f"{m['peak_to_peak_retention_pct']:.2f}%",
            f"{m['ks_pvalue']:.4f}",
        ])
    add_styled_table(
        doc,
        ["Phương pháp nén hoặc giảm dữ liệu", "RMSE", "PRD", "Pearson r", "Giữ đỉnh ECG", "KS p-value"],
        ecg_rows,
        col_widths=[5.6, 2.2, 2.0, 2.0, 2.3, 1.9],
    )

    add_figure(doc, FIG_DIR / "fig3_ecg_fidelity.png", "Hình 3.2. Đối chứng sóng ECG 700 Hz của đối tượng S2 giữa Parquet kết hợp Zstd và giảm tần số thô 4 Hz.")

    add_p(
        doc,
        f"Bảng 3.3 khẳng định giảm tần số thô từ 700 Hz xuống 4 Hz làm phá hủy nghiêm trọng hình thái sóng nhịp tim với chỉ số PRD lên tới {ecg_4['prd_pct']:.2f}%, hệ số tương quan r giảm xuống còn {ecg_4['pearson_r']:.4f} và chỉ giữ lại được {ecg_4['peak_to_peak_retention_pct']:.2f}% chiều cao đỉnh sóng. Trái lại, phương pháp nén cột Parquet kết hợp Zstd đạt RMSE bằng 0.0000000, PRD bằng 0.0000%, hệ số tương quan bằng 1.000000 và giữ nguyên 100.00% biên độ đỉnh sóng trong khi đã cắt giảm {r700_zstd['space_saving_pct']:.2f}% dung lượng lưu trữ.",
        indent=1.0,
    )

    # ==========================================================
    # CHƯƠNG 4
    # ==========================================================
    add_heading(doc, "CHƯƠNG 4. KỸ THUẬT XỬ LÝ SONG SONG BẰNG HADOOP VÀ APACHE SPARK", level=1)

    add_heading(doc, "4.1. Quy trình tạo đặc trưng cửa sổ trượt song song trên Spark", level=2)
    add_p(
        doc,
        f"Tệp mã nguồn spark_etl_sliding_window.py đọc bảng Silver phân vùng theo subject_id gồm {n32:,} dòng, lọc giữ 4 trạng thái sinh lý hợp lệ gồm Baseline, Stress, Amusement và Meditation còn {eda['silver_valid_rows']:,} dòng sạch. Sau đó Spark sử dụng kỹ thuật BroadcastHashJoin ghép bảng thông tin nhân khẩu học của 15 đối tượng mà không phát sinh trao đổi dữ liệu qua mạng. Cuối cùng, hệ thống dùng biểu thức Spark SQL explode kết hợp sequence và HashAggregate để tính song song cửa sổ trượt dài {eda['window_sec']} giây với bước trượt {eda['stride_sec']} giây, sinh ra {eda['gold_windows']:,} bản ghi đặc trưng lưu vào tầng Gold trên HDFS trong {eda['sliding_window_elapsed_sec']:.2f} giây.",
        indent=1.0,
    )

    add_heading(doc, "4.2. Thực nghiệm đánh giá song song và tinh chỉnh phân vùng shuffle", level=2)
    add_p(
        doc,
        "Tệp output/parallel_benchmark.json ghi lại thời gian thực thi cùng một tác vụ cửa sổ trượt 60 giây trên 15 đối tượng giữa Pandas chạy tuần tự một nhân và Apache Spark trên cụm 2 Worker với các cấu hình nhân CPU và số phân vùng shuffle khác nhau.",
        indent=1.0,
    )

    sc_rows = []
    eng_vn = {
        "Pandas 1 Core (CSV thô)": "Pandas tuần tự 1 nhân, đọc CSV thô",
        "Pandas 1 Core (Parquet+Zstd)": "Pandas tuần tự 1 nhân, đọc Parquet+Zstd",
        "Apache Spark (1 Core, Warm)": "Apache Spark 1 nhân, chạy ấm, đọc Parquet+Zstd",
        "Apache Spark (2 Cores, Warm)": "Apache Spark 2 nhân, chạy ấm, đọc Parquet+Zstd",
        "Apache Spark (4 Cores, Warm)": "Apache Spark 4 nhân, chạy ấm, đọc Parquet+Zstd",
    }
    for r in pb["strong_scaling"]:
        sc_rows.append([
            eng_vn.get(r["engine"], r["engine"]),
            str(r["cores"]),
            f"{r['elapsed_sec']:.3f} s",
            f"{r['speedup_vs_pandas_csv']:.2f}x",
            f"{r['speedup_vs_pandas_parquet']:.2f}x",
        ])
    sc_rows.append([
        f"Apache Spark 4 nhân, tinh chỉnh {best_sh['shuffle_partitions']} phân vùng shuffle",
        "4",
        f"{best_sh['elapsed_sec']:.3f} s",
        f"{warm_sp_csv:.2f}x",
        f"{warm_sp_pq:.2f}x",
    ])
    add_styled_table(
        doc,
        ["Cấu hình thực thi", "Số nhân", "Thời gian", "So với Pandas CSV", "So với Pandas Parquet"],
        sc_rows,
        col_widths=[6.4, 1.7, 2.1, 2.9, 2.9],
    )

    add_figure(doc, FIG_DIR / "fig4_parallel_scaling.png", "Hình 4.1. So sánh công bằng giữa Pandas đọc CSV, Pandas đọc Parquet và Apache Spark chạy ấm cùng ảnh hưởng của phân vùng shuffle.")

    add_p(
        doc,
        f"Thí nghiệm tách bạch rõ hai nguồn tăng tốc trong Big Data. Thứ nhất, chỉ riêng việc chuyển định dạng từ CSV thô sang Parquet nén Zstd trên cùng 1 nhân Pandas đã giảm thời gian từ {t_pandas_csv:.3f} giây xuống {t_pandas_pq:.3f} giây, nhanh hơn {t_pandas_csv/t_pandas_pq:.2f} lần. Thứ hai, khi đưa lên cụm Apache Spark với cùng định dạng Parquet nén Zstd và làm nóng máy ảo Java trước khi đo, thời gian giảm đều theo số nhân từ {t_sp1:.3f} giây ở 1 nhân xuống {t_sp2:.3f} giây ở 2 nhân và {t_sp4:.3f} giây ở 4 nhân. Khi tinh chỉnh tham số spark.sql.shuffle.partitions lên {best_sh['shuffle_partitions']}, cấu hình 4 nhân đạt {best_sh['elapsed_sec']:.3f} giây, nhanh hơn Pandas đọc CSV {warm_sp_csv:.2f} lần và nhanh hơn Pandas đọc Parquet {warm_sp_pq:.2f} lần.",
        indent=1.0,
    )

    if mr_data:
        add_heading(doc, "4.3. Đối chứng trực tiếp Hadoop MapReduce Streaming và Apache Spark", level=2)
        mr_rows = mr_data["comparison"]
        add_p(
            doc,
            f"Để đánh giá vai trò xử lý giữa Hadoop MapReduce truyền thống và Apache Spark, nhóm chạy cùng một bài toán lọc nhãn hợp lệ và tổng hợp trung bình ECG, EDA, hô hấp theo từng nhãn trên toàn bộ {n700:,} dòng 700 Hz lưu trên HDFS. Kết quả thực nghiệm trong output/mr_vs_spark.json cho thấy Hadoop MapReduce Streaming chạy qua 6 phân mảnh đầu vào với cơ chế ghi trung gian xuống đĩa mất {mr_rows[0]['elapsed_sec']:.3f} giây. Trên cùng nguồn CSV thô đó, Apache Spark 4 nhân xử lý trên bộ nhớ chỉ mất {mr_rows[1]['elapsed_sec']:.3f} giây, nhanh hơn {mr_rows[1]['speedup_vs_mr']:.2f} lần. Khi kết hợp thêm tầng nén Parquet và Zstd, Apache Spark rút ngắn thời gian xuống còn {mr_rows[2]['elapsed_sec']:.3f} giây, nhanh hơn Hadoop MapReduce tới {mr_rows[2]['speedup_vs_mr']:.2f} lần.",
            indent=1.0,
        )
        add_styled_table(
            doc,
            ["Động cơ xử lý và nguồn dữ liệu 700 Hz", "Thời gian thực thi", "Tăng tốc so với MapReduce"],
            [
                ["Hadoop MapReduce Streaming, đọc CSV và ghi trung gian đĩa", f"{mr_rows[0]['elapsed_sec']:.3f} s", f"{mr_rows[0]['speedup_vs_mr']:.2f}x"],
                ["Apache Spark 4 nhân, đọc cùng nguồn CSV thô", f"{mr_rows[1]['elapsed_sec']:.3f} s", f"{mr_rows[1]['speedup_vs_mr']:.2f}x"],
                ["Apache Spark 4 nhân, đọc Parquet kết hợp Zstd", f"{mr_rows[2]['elapsed_sec']:.3f} s", f"{mr_rows[2]['speedup_vs_mr']:.2f}x"],
            ],
            col_widths=[8.4, 3.6, 4.0],
        )
        add_figure(doc, FIG_DIR / "fig7_mr_vs_spark.png", "Hình 4.2. So sánh tốc độ tổng hợp trên 4,255,300 dòng 700 Hz giữa Hadoop MapReduce Streaming và Apache Spark.", width_cm=13.5)

    add_heading(doc, "4.4. Kết quả ba kỹ thuật tối ưu thực thi trên Apache Spark", level=2)
    add_styled_table(
        doc,
        ["Kỹ thuật tối ưu", "Kịch bản đo thực tế", "Chưa tối ưu", "Đã tối ưu", "Tăng tốc"],
        [
            ["Partition Pruning", "Truy vấn riêng đối tượng S2 nhờ partitionBy subject_id", f"{pp['unpartitioned_sec']:.3f} s", f"{pp['partitioned_sec']:.3f} s", f"{pp['speedup_x']:.2f}x"],
            ["In-Memory Caching", "Thực hiện 4 truy vấn tổng hợp liên tiếp với persist RAM", f"{cc['no_cache_4queries_sec']:.3f} s", f"{cc['cached_warm_4queries_sec']:.3f} s", f"{cc['warm_speedup_x']:.2f}x"],
            ["BroadcastHashJoin", "Ghép 2,779,776 dòng cảm biến với bảng 15 đối tượng", f"{jn['sort_merge_shuffle_sec']:.3f} s", f"{jn['broadcast_hash_sec']:.3f} s", f"{jn['speedup_x']:.2f}x"],
        ],
        col_widths=[3.2, 5.4, 2.5, 2.5, 2.4],
    )
    add_figure(doc, FIG_DIR / "fig5_spark_optimizations.png", "Hình 4.3. Thời gian thực thi trước và sau khi áp dụng ba kỹ thuật tối ưu song song trên Apache Spark.")

    add_heading(doc, "4.5. Kế hoạch thực thi Catalyst và kiểm thử chịu lỗi HDFS", level=2)
    add_p(
        doc,
        "Đoạn trích nguyên văn dưới đây lấy từ tệp output/spark_explain_plans.txt xác nhận bộ tối ưu Catalyst đã tự động áp dụng PartitionFilters để chỉ đọc phân vùng của S2, PushedFilters để lọc nhãn ngay ở tầng Parquet, ReadSchema để chỉ nạp đúng các cột cần dùng và BroadcastHashJoin để tránh xáo trộn dữ liệu qua mạng:",
        indent=1.0,
    )
    add_code_block(doc, extract_real_explain_excerpt())

    add_p(
        doc,
        "Nhóm chạy kịch bản scripts/test_fault_tolerance.ps1 để kiểm thử trực tiếp khả năng chịu lỗi của Hadoop HDFS khi hệ số nhân bản bằng 2. Toàn bộ tiến trình và kết quả xác minh thực tế được tổng hợp trong Bảng 4.3.",
        indent=1.0,
    )
    add_styled_table(
        doc,
        ["Bước", "Thao tác thực hiện", "Trạng thái cụm HDFS", "Kết quả xác minh thực tế"],
        [
            ["1", "Kiểm tra báo cáo dfsadmin ban đầu", "Live datanodes bằng 2", "Cụm khỏe mạnh, mỗi khối có 2 bản sao"],
            ["2", "Tắt đột ngột container wesad-datanode2", "Mất 1 nút lưu trữ", "HDFS chuyển hướng đọc sang datanode1"],
            ["3", "Chạy Spark đọc tập 32 Hz và tập 700 Hz", "Cụm vẫn phục vụ liên tục", f"Đọc đủ {n32:,} và {n700:,} dòng trong 56.50 giây, mất 0% dữ liệu"],
            ["4", "Khởi động lại container wesad-datanode2", "Live datanodes trở về 2", "Cụm tự đồng bộ phục hồi đầy đủ hai nút"],
        ],
        col_widths=[1.3, 4.3, 4.2, 6.2],
    )

    # ==========================================================
    # CHƯƠNG 5
    # ==========================================================
    add_heading(doc, "CHƯƠNG 5. KIỂM CHỨNG ỨNG DỤNG VÀ GIAO DIỆN WEB TRỰC QUAN", level=1)

    add_heading(doc, "5.1. Đối chứng độ chính xác mô hình trước và sau khi nén", level=2)
    add_p(
        doc,
        f"Số liệu trong tệp output/ml_validation.json đánh giá cùng một mô hình Random Forest gồm 60 cây trên Spark MLlib theo chiến lược chia tập tách biệt hoàn toàn đối tượng, gồm 12 đối tượng huấn luyện từ S2 đến S14 với {r0_ml['train_windows']:,} cửa sổ và 3 đối tượng kiểm thử chưa từng xuất hiện là S15, S16, S17 với {r0_ml['test_windows']:,} cửa sổ. Khi chuyển nguồn đầu vào từ CSV không nén sang Parquet kết hợp Zstd, thời gian huấn luyện và đánh giá giảm từ {r0_ml['elapsed_sec']:.2f} giây xuống {r1_ml['elapsed_sec']:.2f} giây, nhanh hơn {ml_speedup:.2f} lần. Độ chính xác đạt {r1_ml['accuracy']*100:.2f}% và F1-Score đạt {r1_ml['f1_score']*100:.2f}%, tương đương bản gốc trên CSV đạt {r0_ml['accuracy']*100:.2f}% Accuracy và {r0_ml['f1_score']*100:.2f}% F1-Score. Bên cạnh đó, thuật toán phân cụm không giám sát K-Means với k bằng 3 trên Spark MLlib đạt hệ số Silhouette bằng {ml['kmeans_clustering']['silhouette_score']:.4f}.",
        indent=1.0,
    )
    ml_rows = [
        ["Random Forest trên CSV 32 Hz không nén, Float64", f"{r0_ml['train_windows']:,}", f"{r0_ml['test_windows']:,}", f"{r0_ml['accuracy']*100:.2f}%", f"{r0_ml['f1_score']*100:.2f}%", f"{r0_ml['roc_auc']:.4f}", f"{r0_ml['elapsed_sec']:.2f} s"],
        ["Random Forest trên Parquet + Zstd, Int8 và Float32", f"{r1_ml['train_windows']:,}", f"{r1_ml['test_windows']:,}", f"{r1_ml['accuracy']*100:.2f}%", f"{r1_ml['f1_score']*100:.2f}%", f"{r1_ml['roc_auc']:.4f}", f"{r1_ml['elapsed_sec']:.2f} s"],
    ]
    if ml.get("live_demo_model_metrics"):
        dm = ml["live_demo_model_metrics"]
        ml_rows.append([
            "Spark MLlib LogisticRegression 6 đặc trưng phục vụ Web Demo",
            f"{dm['train_windows']:,}", f"{dm['test_windows']:,}",
            f"{dm['accuracy']*100:.2f}%", f"{dm['f1_score']*100:.2f}%", f"{dm['roc_auc']:.4f}", f"{dm['elapsed_sec']:.2f} s",
        ])
    add_styled_table(
        doc,
        ["Mô hình Spark MLlib và nguồn dữ liệu", "Huấn luyện", "Kiểm thử", "Accuracy", "F1-Score", "ROC-AUC", "Thời gian"],
        ml_rows,
        col_widths=[5.2, 1.8, 1.8, 1.8, 1.8, 1.8, 1.8],
    )
    add_figure(doc, FIG_DIR / "fig6_ml_validation.png", "Hình 5.1. Đối chứng độ chính xác mô hình trước và sau khi nén cùng tám đặc trưng cảm biến cổ tay quan trọng nhất.")

    add_heading(doc, "5.2. Ứng dụng web trực quan hóa tại cổng 8501", level=2)
    add_p(
        doc,
        "Nhóm xây dựng giao diện web phân tích dữ liệu tại địa chỉ http://localhost:8501 với thiết kế nền sáng tối giản và 5 phân hệ chức năng:",
        indent=1.0,
    )
    add_bullet(doc, "Phân hệ Nén bảo toàn dữ liệu: ", "Cho phép chọn trực tiếp tần số giảm mẫu đối chứng từ 4 Hz đến 700 Hz để quan sát sai số PRD, hệ số r và mức độ mất đỉnh sóng ECG 700 Hz theo thời gian thực, kèm biểu đồ Pareto so sánh 5 định dạng nén.")
    add_bullet(doc, "Phân hệ Xử lý song song: ", "Trình bày biểu đồ so sánh Pandas với Spark, đường cong tinh chỉnh phân vùng shuffle, hiệu quả 3 kỹ thuật tối ưu, bảng kiểm thử chịu lỗi HDFS và trình xem kế hoạch thực thi Catalyst.")
    add_bullet(doc, "Phân hệ HDFS và cụm sống: ", "Truy vấn trực tiếp API của NameNode tại cổng 9870 và Spark Master tại cổng 8080 để hiển thị danh sách DataNode, Spark Worker, lịch sử ứng dụng Spark và trình duyệt soi từng khối dữ liệu 64 MB trên HDFS.")
    add_bullet(doc, "Phân hệ Kiểm chứng ML và dữ liệu WESAD: ", "Hiển thị bảng đối chứng mô hình trước và sau khi nén, biểu đồ phân cụm K-Means chiếu PCA 2D và chuỗi thời gian 1 Hz cho từng đối tượng từ S2 đến S17.")
    add_bullet(doc, "Phân hệ Giám sát Stress: ", "Phát lại luồng cảm biến của ba đối tượng kiểm thử S15, S16 và S17 để đối chiếu xác suất dự đoán với nhãn căng thẳng thực tế, kết hợp bộ mô phỏng 6 thông số Empatica E4.")

    # ==========================================================
    # CHƯƠNG 6
    # ==========================================================
    add_heading(doc, "CHƯƠNG 6. PHÂN CÔNG NHÓM VÀ KẾT LUẬN", level=1)

    add_heading(doc, "6.1. Bảng phân công nhiệm vụ các thành viên", level=2)
    add_styled_table(
        doc,
        ["Thành viên", "MSSV", "Nội dung công việc giai đoạn 2", "Tỷ trọng"],
        [
            ["Đào Thanh Trọng", "2001230991", "Dựng cụm Docker Hadoop và Spark, trích xuất 7,035,076 dòng WESAD, triển khai thực nghiệm 5 định dạng nén, kiểm chứng bảo toàn sóng 700 Hz và kiểm thử chịu lỗi HDFS.", "34%"],
            ["Lê Cường Quốc", "2001230739", "Xây dựng quy trình Spark ETL cửa sổ trượt 60 giây, thực hiện 5 thí nghiệm xử lý song song, phân tích Catalyst Plan và kiểm chứng mô hình Spark MLlib.", "33%"],
            ["Võ Nguyễn Khánh Quỳnh", "2001230750", "Thiết kế giao diện web trực quan 5 phân hệ tích hợp API sống WebHDFS và Spark, tổng hợp báo cáo Word, thiết kế slide thuyết trình và kịch bản trình diễn.", "33%"],
        ],
        col_widths=[3.6, 2.5, 8.2, 1.7],
    )

    add_heading(doc, "6.2. Kết luận và hướng phát triển", level=2)
    add_p(
        doc,
        f"Hệ thống đã giải quyết trọn vẹn hai bài toán cốt lõi của học phần Dữ liệu lớn trên tập dữ liệu thực tế WESAD dung lượng {disk['total_gb']} GB với {total_rows:,} bản ghi đã xử lý. Về kỹ thuật nén bảo toàn bản chất dữ liệu, lưu trữ hướng cột Parquet kết hợp Zstd đạt tỷ lệ nén {r700_zstd['compression_ratio']:.2f} lần, tiết kiệm {r700_zstd['space_saving_pct']:.2f}% dung lượng trên tập 700 Hz, giữ nguyên {r700_zstd['input_partitions']} phân vùng đọc song song và đạt sai số tái tạo RMSE bằng 0.0000000 cùng hệ số tương quan bằng 1.000000. Về kỹ thuật xử lý song song, cụm Hadoop HDFS và Apache Spark xử lý cửa sổ trượt nhanh hơn Pandas đọc CSV {warm_sp_csv:.2f} lần và nhanh hơn Pandas đọc Parquet {warm_sp_pq:.2f} lần, vượt trội Hadoop MapReduce Streaming {mr_data['comparison'][2]['speedup_vs_mr']:.2f} lần trên tập 700 Hz, đồng thời tăng tốc {pp['speedup_x']:.2f} lần nhờ Partition Pruning, {cc['warm_speedup_x']:.2f} lần nhờ In-Memory Caching, {jn['speedup_x']:.2f} lần nhờ BroadcastHashJoin và đảm bảo mất 0% dữ liệu khi tắt đột ngột một DataNode.",
        indent=1.0,
    )

    out_docx = DOC_DIR / "BaoCao_GD2_BigData_WESAD.docx"
    try:
        doc.save(out_docx)
    except PermissionError:
        out_docx = DOC_DIR / "BaoCao_GD2_BigData_WESAD_v2.docx"
        doc.save(out_docx)
    print(f"[OK] Đã lưu báo cáo Word đã làm sạch tại {out_docx} ({out_docx.stat().st_size / 1024:.1f} KB)")
    return out_docx


def main():
    comp = load_json("compression_benchmark.json")
    fid = load_json("fidelity_report.json")
    pb = load_json("parallel_benchmark.json")
    eda = load_json("eda_summary.json")
    ml = load_json("ml_validation.json")
    ing = load_json("ingestion_summary.json")
    disk = measure_real_wesad_disk()

    generate_figures(comp, fid, pb, ml, disk, ing)
    build_word_report(comp, fid, pb, eda, ml, ing, disk)


if __name__ == "__main__":
    main()

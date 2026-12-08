"""
Step 6 - Generate Complete Academic Word Report (GD2) with Real Experimental Data & High-Res Figures
Output:
  - docs/figures/fig1_architecture.png .. fig6_ml_validation.png
  - docs/BaoCao_GD2_BigData_WESAD.docx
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
from docx.oxml import OxmlElement, parse_xml
from docx.oxml.ns import nsdecls, qn
from docx.shared import Cm, Inches, Pt, RGBColor


BASE_DIR = Path(r"D:\ThucHanhBigData\DOAN\GD2")
OUT_DIR = BASE_DIR / "output"
DOC_DIR = BASE_DIR / "docs"
FIG_DIR = DOC_DIR / "figures"
FIG_DIR.mkdir(parents=True, exist_ok=True)


def load_json(name: str) -> dict:
    return json.loads((OUT_DIR / name).read_text(encoding="utf-8"))


# ============================================================
# 1. GENERATE 6 HIGH-RES PUBLICATION FIGURES FROM REAL DATA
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


def generate_figures(comp: dict, fid: dict, pb: dict, ml: dict):
    setup_mpl()

    # --- FIG 1: SYSTEM ARCHITECTURE & DATA FLOW ---
    fig, ax = plt.subplots(figsize=(11, 4.4))
    ax.set_xlim(0, 11)
    ax.set_ylim(0, 4.4)
    ax.axis("off")

    boxes = [
        (0.25, 1.35, 1.85, 1.9, "#F5F5F5", "#222222", "1. DỮ LIỆU THÔ\nWESAD (16.43 GB)", "15 đối tượng (S2..S17)\n700 Hz Chest + 4-64 Hz Wrist\nTrích xuất: 7.03M dòng CSV"),
        (2.45, 1.35, 1.95, 1.9, "#FFFFFF", "#222222", "2. HADOOP HDFS\n(Tầng Bronze)", "1 NameNode + 2 DataNodes\nBlock 64 MB | Replication = 2\n712.4 MB CSV (6 blocks 700Hz)"),
        (4.75, 1.35, 1.95, 1.9, "#FFFFFF", "#15803D", "3. NÉN BẢO TOÀN\n(Tầng Silver)", "Parquet + Zstd / Snappy / ORC\nRLE + Dictionary + Delta\nGiảm 84.7% | RMSE = 0.0"),
        (7.05, 1.35, 1.95, 1.9, "#FFFFFF", "#C2410C", "4. APACHE SPARK\n(Xử lý Song song)", "1 Master + 2 Workers (4 Cores)\nSliding Window 60s/10s\nPruning · Cache · Broadcast"),
        (9.35, 1.35, 1.45, 1.9, "#F5F5F5", "#222222", "5. KIỂM CHỨNG\n& WEB APP", "Spark MLlib RF/KMeans\nΔF1 = 0.0046 (5.45x)\nWeb UI :8501"),
    ]
    for x, y, w, h, fc, ec, title, desc in boxes:
        rect = mpatches.FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.06,rounding_size=0.12", facecolor=fc, edgecolor=ec, linewidth=1.6)
        ax.add_patch(rect)
        ax.text(x + w / 2, y + h - 0.38, title, ha="center", va="center", fontsize=8.8, fontweight="bold", color="#111111")
        ax.text(x + w / 2, y + 0.62, desc, ha="center", va="center", fontsize=7.6, color="#444444", linespacing=1.45)

    for x_arr in [2.15, 4.45, 6.75, 9.05]:
        ax.annotate("", xy=(x_arr + 0.25, 2.3), xytext=(x_arr, 2.3), arrowprops=dict(arrowstyle="->", lw=1.8, color="#333333"))

    ax.text(5.5, 3.85, "KIẾN TRÚC HỆ THỐNG BIG DATA MEDALLION — HADOOP HDFS & APACHE SPARK (WESAD GĐ2)", ha="center", va="center", fontsize=11.5, fontweight="bold", color="#111111")
    ax.text(5.5, 0.55, "Mạng cụm Docker (bigdata-net): NameNode (:9870) · DataNode1/2 (:9864/9865) · Spark Master (:8080) · Workers 1/2 (:8081/8082) · Web Dashboard (:8501)", ha="center", va="center", fontsize=8.3, color="#555555")
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig1_architecture.png", dpi=200, bbox_inches="tight")
    plt.close(fig)

    # --- FIG 2: COMPRESSION 700HZ (SIZE + READ TIME & PARTITIONS) ---
    df7 = pd.DataFrame(comp["dataset_700hz"])
    short_l = ["CSV 700Hz\nthô", "CSV + Gzip\n(1 part)", "Parquet +\nSnappy", "Parquet +\nZstd (F64)", "Parquet +\nZstd (Opt)"]
    colors = ["#9CA3AF", "#B91C1C", "#6B7280", "#111111", "#374151"]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.2))
    b1 = ax1.bar(short_l, df7["logical_mb"], color=colors, width=0.58)
    ax1.set_title("Dung lượng HDFS (MB) — Raw 700 Hz (4.25M dòng)", fontweight="bold", pad=10)
    ax1.set_ylabel("Dung lượng (MB)")
    ax1.set_ylim(0, df7["logical_mb"].max() * 1.22)
    for bar, mb, sv in zip(b1, df7["logical_mb"], df7["space_saving_pct"]):
        ax1.text(bar.get_x() + bar.get_width() / 2, mb + 7, f"{mb:.1f} MB\n(-{sv:.1f}%)", ha="center", va="bottom", fontsize=8.2)

    b2 = ax2.bar(short_l, df7["read_agg_sec"], color=colors, width=0.58)
    ax2.set_title("Thời gian đọc + Tổng hợp Spark (s) & Số Partitions", fontweight="bold", pad=10)
    ax2.set_ylabel("Thời gian (giây)")
    ax2.set_ylim(0, df7["read_agg_sec"].max() * 1.24)
    for bar, sec, pt in zip(b2, df7["read_agg_sec"], df7["input_partitions"]):
        ax2.text(bar.get_x() + bar.get_width() / 2, sec + 0.14, f"{sec:.2f}s\n({pt} parts)", ha="center", va="bottom", fontsize=8.2)

    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig2_compression_700hz.png", dpi=200, bbox_inches="tight")
    plt.close(fig)

    # --- FIG 3: ECG 700 HZ MORPHOLOGY CONTRAST ---
    wave = pd.read_parquet(OUT_DIR / "waveform_compare_s2.parquet")
    sub = wave[(wave["time_sec"] >= 1.0) & (wave["time_sec"] <= 4.0)]
    fig, ax = plt.subplots(figsize=(10.5, 4.0))
    ax.fill_between(sub["time_sec"], sub["ecg_raw_700hz"], sub["ecg_lossy_4hz_mean"], color="#B91C1C", alpha=0.10, label="Phần thông tin sóng bị mất do Downsample 4 Hz")
    ax.plot(sub["time_sec"], sub["ecg_raw_700hz"], color="#111111", lw=1.6, label="ECG Gốc 700 Hz (CSV 374.2 MB)")
    ax.plot(sub["time_sec"], sub["ecg_parquet_zstd_opt_700hz"], color="#15803D", lw=1.3, ls=":", label="Parquet + Zstd 700 Hz (57.4 MB | PRD = 0.0%, r = 1.000)")
    ax.plot(sub["time_sec"], sub["ecg_lossy_4hz_mean"], color="#B91C1C", lw=1.5, label="Downsample thô 4 Hz mean (PRD = 93.2%, mất 79.3% đỉnh R-peak)")
    ax.set_title("Đối chứng Hình thái Sóng ECG 700 Hz (Đối tượng S2 — Trạng thái Stress)", fontweight="bold", pad=10)
    ax.set_xlabel("Thời gian (giây)")
    ax.set_ylabel("Biên độ ECG (mV)")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.17), ncol=2, frameon=False, fontsize=8.8)
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig3_ecg_fidelity.png", dpi=200, bbox_inches="tight")
    plt.close(fig)

    # --- FIG 4: PARALLEL SCALING & SHUFFLE U-CURVE ---
    sh = pd.DataFrame(pb["shuffle_partitions_tuning"])
    best_sh = sh.loc[sh["elapsed_sec"].idxmin()]
    labels_sc = ["Pandas\n(1C tuần tự)", "Spark 1C\n(Cold)", "Spark 2C\n(Cold)", "Spark 4C\n(Cold)", "Spark 4C\n(Warm 16p)"]
    vals_sc = [r["elapsed_sec"] for r in pb["strong_scaling"]] + [float(best_sh["elapsed_sec"])]
    cols_sc = ["#B91C1C", "#9CA3AF", "#9CA3AF", "#6B7280", "#111111"]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.1))
    bars = ax1.bar(labels_sc, vals_sc, color=cols_sc, width=0.56)
    ax1.set_title("Sliding Window 60s/10s (2.78M dòng): Pandas vs Spark", fontweight="bold", pad=10)
    ax1.set_ylabel("Thời gian thực thi (giây)")
    ax1.set_ylim(0, max(vals_sc) * 1.22)
    base_p = vals_sc[0]
    for bar, v in zip(bars, vals_sc):
        ax1.text(bar.get_x() + bar.get_width() / 2, v + 0.2, f"{v:.2f}s\n({base_p/v:.1f}x)", ha="center", va="bottom", fontsize=8.4)

    ax2.plot(sh["shuffle_partitions"], sh["elapsed_sec"], marker="o", color="#111111", lw=2.0, markersize=7)
    ax2.scatter([best_sh["shuffle_partitions"]], [best_sh["elapsed_sec"]], color="#C2410C", s=90, zorder=5, label=f"Điểm tối ưu ({int(best_sh['shuffle_partitions'])} parts = {best_sh['elapsed_sec']:.3f}s)")
    for x, y in zip(sh["shuffle_partitions"], sh["elapsed_sec"]):
        ax2.annotate(f"{y:.3f}s", (x, y), textcoords="offset points", xytext=(0, 9), ha="center", fontsize=8.8)
    ax2.set_title("Đường cong chữ U — Tinh chỉnh shuffle.partitions (4 Cores)", fontweight="bold", pad=10)
    ax2.set_xlabel("spark.sql.shuffle.partitions")
    ax2.set_ylabel("Thời gian thực thi (giây)")
    ax2.set_ylim(0, sh["elapsed_sec"].max() * 1.25)
    ax2.legend(loc="upper right", frameon=False, fontsize=8.5)
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig4_parallel_scaling.png", dpi=200, bbox_inches="tight")
    plt.close(fig)

    # --- FIG 5: 3 SPARK OPTIMIZATION SPEEDUPS ---
    pp, cc, jn = pb["partition_pruning"], pb["caching"], pb["join_optimization"]
    cats = ["Partition Pruning\n(Lọc 1/15 đối tượng S2)", "In-Memory Caching\n(4 truy vấn lặp)", "BroadcastHashJoin\n(Ghép Metadata 15 người)"]
    before = [pp["unpartitioned_sec"], cc["no_cache_4queries_sec"], jn["sort_merge_shuffle_sec"]]
    after = [pp["partitioned_sec"], cc["cached_warm_4queries_sec"], jn["broadcast_hash_sec"]]
    sps = [pp["speedup_x"], cc["warm_speedup_x"], jn["speedup_x"]]

    x = np.arange(len(cats))
    w = 0.34
    fig, ax = plt.subplots(figsize=(9.5, 4.0))
    b_bef = ax.bar(x - w / 2, before, width=w, color="#CBD5E1", label="Chưa tối ưu")
    b_aft = ax.bar(x + w / 2, after, width=w, color="#111111", label="Đã tối ưu Spark")
    ax.set_xticks(x)
    ax.set_xticklabels(cats)
    ax.set_ylabel("Thời gian thực thi (giây)")
    ax.set_title("Hiệu quả 3 Kỹ thuật Tối ưu Song song trong Apache Spark", fontweight="bold", pad=10)
    ax.set_ylim(0, max(before) * 1.24)
    for bar, v in zip(b_bef, before):
        ax.text(bar.get_x() + bar.get_width() / 2, v + 0.08, f"{v:.2f}s", ha="center", va="bottom", fontsize=8.6)
    for bar, v, sp in zip(b_aft, after, sps):
        ax.text(bar.get_x() + bar.get_width() / 2, v + 0.08, f"{v:.2f}s\n({sp}x)", ha="center", va="bottom", fontsize=8.6, fontweight="bold")
    ax.legend(loc="upper right", frameon=False)
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig5_spark_optimizations.png", dpi=200, bbox_inches="tight")
    plt.close(fig)

    # --- FIG 6: DOWNSTREAM ML VALIDATION & FEATURE IMPORTANCE ---
    r0, r1 = ml["downstream_fidelity_comparison"]
    fi = pd.DataFrame(ml["feature_importance"][:8])

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.0))
    metrics_l = ["Accuracy (%)", "F1-Score (%)", "ROC-AUC (%)"]
    v_csv = [r0["accuracy"] * 100, r0["f1_score"] * 100, r0["roc_auc"] * 100]
    v_par = [r1["accuracy"] * 100, r1["f1_score"] * 100, r1["roc_auc"] * 100]
    xm = np.arange(3)
    b1 = ax1.bar(xm - 0.18, v_csv, width=0.35, color="#CBD5E1", label=f"CSV thô ({r0['elapsed_sec']}s)")
    b2 = ax1.bar(xm + 0.18, v_par, width=0.35, color="#111111", label=f"Parquet+Zstd ({r1['elapsed_sec']}s — 5.45x)")
    ax1.set_xticks(xm)
    ax1.set_xticklabels(metrics_l)
    ax1.set_ylim(0, 112)
    ax1.set_ylabel("Điểm số (%)")
    ax1.set_title("Đối chứng Chất lượng ML: Trước nén vs Sau nén", fontweight="bold", pad=10)
    for bar, v in zip(b1, v_csv):
        ax1.text(bar.get_x() + bar.get_width() / 2, v + 1.5, f"{v:.1f}%", ha="center", fontsize=8.2)
    for bar, v in zip(b2, v_par):
        ax1.text(bar.get_x() + bar.get_width() / 2, v + 1.5, f"{v:.1f}%", ha="center", fontsize=8.2, fontweight="bold")
    ax1.legend(loc="lower center", bbox_to_anchor=(0.5, -0.22), ncol=2, frameon=False, fontsize=8.4)

    ax2.barh(fi["feature"][::-1], fi["importance"][::-1] * 100, color="#111111", height=0.62)
    ax2.set_title("Top 8 Đặc trưng Cổ tay Quan trọng nhất (Spark RF)", fontweight="bold", pad=10)
    ax2.set_xlabel("Độ quan trọng (%)")
    ax2.set_xlim(0, fi["importance"].max() * 125)
    for idx, val in enumerate(fi["importance"][::-1] * 100):
        ax2.text(val + 0.4, idx, f"{val:.1f}%", va="center", fontsize=8.4)

    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig6_ml_validation.png", dpi=200, bbox_inches="tight")
    plt.close(fig)
    print("[OK] Generated 6 high-resolution figures in", FIG_DIR)


# ============================================================
# 2. BUILD ACADEMIC WORD REPORT (.DOCX)
# ============================================================
def set_cell_shading(cell, fill_hex: str):
    tcPr = cell._tc.get_or_add_tcPr()
    tcPr.append(parse_xml(f'<w:shd {nsdecls("w")} w:fill="{fill_hex}"/>'))


def set_table_borders(table, color="CCCCCC"):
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

    # Header row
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

    # Data rows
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
    run = p.add_run()
    run.add_picture(str(img_path), width=Cm(width_cm))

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
    run.font.size = Pt(9.2)
    doc.add_paragraph()


def build_word_report(comp: dict, fid: dict, pb: dict, eda: dict, ml: dict, ing: dict):
    doc = Document()

    # Page setup: A4, standard Vietnam academic margins
    for sec in doc.sections:
        sec.page_width = Cm(21.0)
        sec.page_height = Cm(29.7)
        sec.top_margin = Cm(2.5)
        sec.bottom_margin = Cm(2.5)
        sec.left_margin = Cm(3.0)
        sec.right_margin = Cm(2.0)

    # Normal style font
    normal = doc.styles["Normal"]
    normal.font.name = "Times New Roman"
    normal.font.size = Pt(13)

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
    center_line("HỌC PHẦN: NHẬP MÔN / THỰC HÀNH DỮ LIỆU LỚN (BIG DATA)", 13.5, bold=True, after=24)

    center_line("CHỦ ĐỀ 3:", 14, bold=True, after=6)
    center_line("XÂY DỰNG HỆ THỐNG NÉN BẢO TOÀN BẢN CHẤT DỮ LIỆU", 16, bold=True, after=4)
    center_line("VÀ XỬ LÝ SONG SONG DỮ LIỆU CẢM BIẾN SỨC KHỎE (WESAD)", 16, bold=True, after=4)
    center_line("BẰNG APACHE HADOOP HDFS VÀ APACHE SPARK", 15, bold=True, after=32)

    add_styled_table(
        doc,
        ["STT", "Họ và tên sinh viên", "Mã số sinh viên", "Vai trò chính trong đồ án"],
        [
            ["1", "Đào Thanh Trọng", "2001230991", "Hạ tầng Hadoop/Spark, Kỹ thuật nén & Kiểm thử chịu lỗi HDFS"],
            ["2", "Lê Cường Quốc", "2001230739", "Xử lý song song Apache Spark, Benchmark Scaling & MLlib"],
            ["3", "Võ Nguyễn Khánh Quỳnh", "2001230750", "Trực quan hóa Web Dashboard, Tổng hợp Báo cáo & Slide Demo"],
        ],
        col_widths=[1.4, 5.0, 3.2, 6.4],
    )

    doc.add_paragraph()
    center_line("Giảng viên hướng dẫn: ...........................................................", 13, italic=True, after=40)
    center_line("TP. Hồ Chí Minh, tháng 12 năm 2026", 13, italic=True, after=0)
    doc.add_page_break()

    # ==========================================================
    # CHƯƠNG 1: TỔNG QUAN ĐỀ TÀI & ĐỊNH HƯỚNG TRỌNG TÂM BIG DATA
    # ==========================================================
    add_heading(doc, "CHƯƠNG 1. TỔNG QUAN ĐỀ TÀI VÀ ĐỊNH HƯỚNG BIG DATA", level=1)

    add_heading(doc, "1.1. Đặt vấn đề và bối cảnh dữ liệu cảm biến sức khỏe", level=2)
    add_p(
        doc,
        "Các thiết bị đeo thông minh (như đồng hồ Empatica E4, dây đeo ngực RespiBAN) ghi nhận liên tục nhiều kênh tín hiệu sinh lý ở tần số cao từ 4 Hz đến 700 Hz (điện tâm đồ ECG, điện da EDA, mạch máu BVP, điện cơ EMG, hô hấp, nhiệt độ da và gia tốc 3 trục). Khi mở rộng lên nhiều người dùng trong thời gian dài, dữ liệu cảm biến nhanh chóng đạt quy mô hàng chục đến hàng trăm triệu bản ghi, vượt quá khả năng lưu trữ đơn máy và xử lý tuần tự bằng các công cụ truyền thống như Pandas.",
        indent=1.0,
    )
    add_p(
        doc,
        "Tiếp thu góp ý chuyên môn của giảng viên sau Giai đoạn 1, đồ án Giai đoạn 2 chuyển trọng tâm cốt lõi sang hai bài toán kỹ thuật đặc trưng của học phần Dữ liệu lớn (Big Data) thay vì dàn trải vào huấn luyện học máy:",
        indent=1.0,
    )
    add_bullet(
        doc,
        "Trọng tâm 1 — Kỹ thuật nén nhưng không làm mất bản chất dữ liệu: ",
        "Giải quyết bài toán phình to dung lượng của chuỗi thời gian cảm biến 700 Hz bằng các định dạng lưu trữ hướng cột phân tán (Parquet, ORC) kết hợp mã hóa RLE/Dictionary/Delta và thuật toán nén Zstd/Snappy, đồng thời chứng minh định lượng bằng sai số tái tạo (RMSE, PRD%, Pearson r) và đối chứng với phương pháp giảm tần số thô (downsampling) làm phá hủy đỉnh sóng ECG.",
    )
    add_bullet(
        doc,
        "Trọng tâm 2 — Kỹ thuật xử lý song song bằng Apache Hadoop và Apache Spark: ",
        "Xây dựng cụm phân tán nhiều node thực tế (1 NameNode + 2 DataNodes; 1 Spark Master + 2 Spark Workers), thực nghiệm chia mảnh HDFS Block 64 MB, chịu lỗi sao lưu (Replication = 2), và đo đạc tăng tốc song song trên Spark (Sliding Window, Partition Pruning, In-Memory Caching, BroadcastHashJoin, Shuffle Tuning và phân tích Catalyst Execution Plan).",
    )
    add_bullet(
        doc,
        "Phần ứng dụng & Kiểm chứng gọn nhẹ: ",
        "Sử dụng Spark MLlib (Random Forest & K-Means) để vừa chứng minh tính ứng dụng phát hiện Stress, vừa kiểm chứng chéo rằng dữ liệu sau nén giảm >76% dung lượng vẫn giữ nguyên độ chính xác mô hình (chênh lệch F1 ≈ 0%).",
    )

    add_heading(doc, "1.2. Khảo sát bộ dữ liệu thật WESAD (16.43 GB — 15 đối tượng)", level=2)
    add_p(
        doc,
        "Bộ dữ liệu chính thức WESAD (Wearable Stress and Affect Detection — UCI #465) được tải đầy đủ 15/15 đối tượng (S2 đến S11 và S13 đến S17; theo chuẩn gốc bỏ qua S1 và S12 do lỗi phần cứng khi thu thập), tổng dung lượng sau giải nén đạt 16.43 GB (riêng 15 tệp đồng bộ S*.pkl chiếm 13.2 GB). Khảo sát trực tiếp schema gốc trong S2.pkl cho thấy một phát hiện quan trọng về lãng phí lưu trữ:",
        indent=1.0,
    )

    add_styled_table(
        doc,
        ["Nhóm cảm biến", "Kênh tín hiệu", "Tần số gốc", "Số mẫu (riêng S2)", "Kiểu gốc", "Đặc điểm tối ưu nén"],
        [
            ["RespiBAN (Ngực)", "ECG, EDA, EMG, Resp, ACC (3 trục)", "700 Hz", "4,255,300", "float64", "ADC 12-16 bit; Parquet+Zstd nén 6.52x, giữ 100% sóng"],
            ["RespiBAN (Ngực)", "Temp", "700 Hz", "4,255,300", "float32", "Biến thiên chậm, nén Delta + Zstd rất mạnh"],
            ["Nhãn trạng thái", "label (0,1,2,3,4,6,7)", "700 Hz", "4,255,300", "int32", "Lặp liên tục -> int8 + RLE nén >99%, sai số = 0"],
            ["Empatica E4 (Tay)", "BVP (PPG mạch máu)", "64 Hz", "389,056", "float64", "Tối ưu float32 + Zstd, bảo toàn biên độ mạch"],
            ["Empatica E4 (Tay)", "ACC (3 trục)", "32 Hz", "194,528", "float64", "Giá trị nguyên [-128, 127] -> ép int8 giảm 8x, sai số = 0"],
            ["Empatica E4 (Tay)", "EDA, TEMP", "4 Hz", "24,316", "float64", "Tối ưu float32 + Zstd, giữ nguyên độ chính xác"],
        ],
        col_widths=[2.8, 3.6, 1.8, 2.3, 1.6, 3.9],
    )

    # ==========================================================
    # CHƯƠNG 2: KIẾN TRÚC HỆ THỐNG & LUỒNG HOẠT ĐỘNG
    # ==========================================================
    add_heading(doc, "CHƯƠNG 2. KIẾN TRÚC HỆ THỐNG, CÔNG NGHỆ VÀ LUỒNG HOẠT ĐỘNG", level=1)

    add_heading(doc, "2.1. Kiến trúc Medallion 3 tầng trên cụm Docker phân tán", level=2)
    add_p(
        doc,
        "Hệ thống được triển khai hoàn chỉnh bằng Docker Compose trên mạng nội bộ bigdata-net gồm 7 container độc lập mô phỏng đúng một cụm Big Data đa node thực tế, tuân thủ kiến trúc Lakehouse Medallion (Bronze -> Silver -> Gold):",
        indent=1.0,
    )
    add_figure(doc, FIG_DIR / "fig1_architecture.png", "Hình 2.1. Kiến trúc hệ thống Big Data Medallion và luồng xử lý dữ liệu WESAD.")

    add_styled_table(
        doc,
        ["Container", "Vai trò công nghệ", "Cổng truy cập", "Cấu hình tài nguyên / Chức năng"],
        [
            ["wesad-namenode", "Hadoop HDFS NameNode", "9870 (Web) / 9000 (RPC)", "Quản lý metadata HDFS, WebHDFS, chia block 64 MB"],
            ["wesad-datanode1", "Hadoop HDFS DataNode 1", "9864", "Lưu trữ block vật lý phân tán (bản sao 1)"],
            ["wesad-datanode2", "Hadoop HDFS DataNode 2", "9865", "Lưu trữ block phân tán & chịu lỗi (replication = 2)"],
            ["wesad-spark-master", "Apache Spark Master 3.5.1", "8080 (Master) / 4040 (UI)", "Điều phối lịch chạy DAG, phân phát task cho Workers"],
            ["wesad-spark-worker-1", "Apache Spark Worker 1", "8081", "2 CPU Cores, 2 GB RAM — thực thi PySpark song song"],
            ["wesad-spark-worker-2", "Apache Spark Worker 2", "8082", "2 CPU Cores, 2 GB RAM — thực thi PySpark song song"],
            ["wesad-dashboard", "Streamlit Web Application", "8501", "Ứng dụng web trực quan hóa kết nối sống WebHDFS & Spark"],
        ],
        col_widths=[3.4, 3.6, 3.3, 5.7],
    )

    add_heading(doc, "2.2. Giải thích luồng hoạt động và cấu trúc mã nguồn", level=2)
    add_p(
        doc,
        "Toàn bộ quy trình vận hành khép kín từ tệp .pkl thô tới giao diện web trực quan gồm 5 bước tuần tự, mỗi bước tương ứng một module mã nguồn rõ ràng trong thư mục D:\\ThucHanhBigData\\DOAN\\GD2\\src:",
        indent=1.0,
    )

    add_styled_table(
        doc,
        ["Bước", "Tệp mã nguồn", "Đầu vào -> Đầu ra", "Cơ chế hoạt động chi tiết"],
        [
            ["1. Nạp Bronze", "src/ingestion/\nextract_wesad_to_bronze.py", "WESAD/S*.pkl ->\nHDFS /wesad/bronze/*", "Trích xuất 15 đối tượng 32 Hz (2,779,776 dòng, 338.18 MB), 1 tệp nguyên bản 700 Hz của S2 (4,255,300 dòng, 374.23 MB) và bảng nhân khẩu học subjects_metadata.csv (15 người)."],
            ["2. Benchmark Nén", "src/compression/\nbenchmark_compression.py", "HDFS Bronze CSV ->\nHDFS /wesad/silver/*", "Ghi song song trên Spark ra 5 định dạng (CSV, CSV+Gzip, Parquet+Snappy, Parquet+Zstd, ORC+Zlib) + bản tối ưu Int8/Float32 phân vùng theo subject_id. Đo trực tiếp byte HDFS qua Hadoop JVM FileSystem API."],
            ["3. Kiểm chứng bảo toàn", "src/compression/\nverify_data_fidelity.py", "Bronze CSV vs Silver Parquet -> fidelity_report.json", "So sánh từng dòng & từng kênh cảm biến giữa dữ liệu gốc và nén (Row count, MaxAbsError, RMSE, PRD%, Pearson r, KS-test); đối chứng trực tiếp sóng ECG 700 Hz với downsampling 4 Hz/32 Hz."],
            ["4. Xử lý song song", "src/parallel/\nspark_etl_sliding_window.py\nbenchmark_scaling.py", "HDFS Silver ->\nHDFS /wesad/gold/* &\nparallel_benchmark.json", "Thực hiện Broadcast Join metadata + Sliding Window 60s/10s tạo 4,494 cửa sổ đặc trưng. Đo 5 thực nghiệm: Pandas vs Spark 1/2/4 cores, Partition Pruning, Caching, Broadcast Join, Shuffle Tuning và xuất Catalyst explain()."],
            ["5. ML & Web App", "src/ml/spark_ml_validation.py\nsrc/app/dashboard.py", "HDFS Gold ->\nml_validation.json &\nWeb :8501", "Chạy Spark MLlib Random Forest (Subject-Aware Split: 12 Train / 3 Test S15-S17) so sánh trước & sau nén + K-Means PCA 2D. Web Dashboard kết nối trực tiếp WebHDFS/Spark API hiển thị 5 phân hệ tương tác."],
        ],
        col_widths=[1.9, 4.0, 3.4, 6.7],
    )

    # ==========================================================
    # CHƯƠNG 3: KỸ THUẬT NÉN KHÔNG LÀM MẤT BẢN CHẤT DỮ LIỆU
    # ==========================================================
    add_heading(doc, "CHƯƠNG 3. KỸ THUẬT NÉN KHÔNG LÀM MẤT BẢN CHẤT DỮ LIỆU", level=1)

    add_heading(doc, "3.1. Lưu trữ phân tán và chia Block trên Hadoop HDFS", level=2)
    add_p(
        doc,
        "Sau khi trích xuất tổng cộng 7,035,076 bản ghi (712.41 MB CSV) và đẩy lên HDFS với cấu hình dfs.blocksize = 64 MB và dfs.replication = 2, lệnh kiểm tra hdfs fsck /wesad/bronze/raw_700hz_s2 -files -blocks -locations xác nhận tệp S2_chest_700hz.csv (392,409,418 bytes = 374.23 MB) được Hadoop tự động cắt thành đúng 6 block (5 block kích thước 64 MB và 1 block cuối 54.23 MB), mỗi block có đủ 2 bản sao sống (Live_repl = 2) đặt đồng thời trên datanode1 (172.23.0.4) và datanode2 (172.23.0.5), đạt trạng thái HEALTHY 100%.",
        indent=1.0,
    )

    add_heading(doc, "3.2. Kết quả thực nghiệm so sánh 5 định dạng và thuật toán nén", level=2)
    add_p(
        doc,
        "Bảng 3.1 và Bảng 3.2 tổng hợp kết quả đo trực tiếp từ cụm Hadoop HDFS + Apache Spark trên cả hai tập dữ liệu: bộ Raw 700 Hz (4,255,300 dòng trong 1 tệp lớn) và bộ Multimodal 32 Hz (15 đối tượng, 2,779,776 dòng).",
        indent=1.0,
    )

    rows_700 = []
    for r in comp["dataset_700hz"]:
        rows_700.append([
            r["name"],
            f"{r['logical_mb']:.2f}",
            f"{r['compression_ratio']:.2f}x",
            f"{r['space_saving_pct']:.1f}%",
            f"{r['write_sec']:.2f}",
            f"{r['read_agg_sec']:.2f}",
            str(r["input_partitions"]),
            "Có" if r["splittable"] else "Không",
        ])
    add_styled_table(
        doc,
        ["Định dạng & Codec (Raw 700 Hz)", "MB", "Tỷ lệ nén", "Tiết kiệm", "Ghi (s)", "Đọc+Agg (s)", "Parts", "Splittable"],
        rows_700,
        col_widths=[4.8, 1.5, 1.7, 1.7, 1.4, 1.9, 1.3, 1.7],
    )

    add_figure(doc, FIG_DIR / "fig2_compression_700hz.png", "Hình 3.1. So sánh dung lượng HDFS, tốc độ đọc và số Spark Partitions trên bộ Raw 700 Hz (4.25M dòng).")

    rows_32 = []
    for r in comp["dataset_32hz"]:
        rows_32.append([
            r["name"],
            f"{r['logical_mb']:.2f}",
            f"{r['compression_ratio']:.2f}x",
            f"{r['space_saving_pct']:.1f}%",
            f"{r['write_sec']:.2f}",
            f"{r['read_agg_sec']:.2f}",
            f"{r['read_speedup_x']:.2f}x",
            str(r["input_partitions"]),
        ])
    add_styled_table(
        doc,
        ["Định dạng & Codec (15 đối tượng 32 Hz)", "MB", "Tỷ lệ nén", "Tiết kiệm", "Ghi (s)", "Đọc+Agg (s)", "Tăng tốc", "Parts"],
        rows_32,
        col_widths=[5.0, 1.5, 1.6, 1.6, 1.4, 1.8, 1.7, 1.4],
    )

    add_p(doc, "Phân tích kỹ thuật rút ra từ kết quả thực nghiệm:", bold_prefix="Nhận xét chuyên sâu: ")
    add_bullet(
        doc,
        "Nhược điểm nghiêm trọng của nén dòng CSV + Gzip trong Big Data: ",
        "Mặc dù CSV + Gzip giảm được 72.5% dung lượng (374.23 MB -> 102.99 MB), Gzip là thuật toán không hỗ trợ chia mảnh (Non-splittable). Khi Spark đọc lại tệp .csv.gz, số phân vùng đầu vào sụt xuống còn 1 (Parts = 1), buộc chỉ 1 CPU core giải nén tuần tự dẫn tới thời gian đọc tăng lên 6.92s — chậm gần gấp đôi CSV không nén (3.62s) và thời gian ghi lên đến 36.90s.",
    )
    add_bullet(
        doc,
        "Ưu thế toàn diện của lưu trữ hướng cột Parquet + Zstd: ",
        "Parquet tổ chức dữ liệu theo cột kết hợp Run-Length Encoding (RLE — nén cột label lặp liên tục gần như về 0 byte), Dictionary Encoding và Delta Encoding (cột time_sec tăng đều), cộng thêm nén khối Zstd. Trên tập 700 Hz, Parquet + Zstd (Float64) đạt tỷ lệ nén 6.52x (giảm 84.7%, chỉ còn 57.36 MB), vẫn giữ nguyên 6 partitions song song và đọc+tổng hợp chỉ trong 0.80s (nhanh hơn CSV 4.55x và nhanh hơn CSV+Gzip 8.7x). Trên tập 32 Hz, Parquet + Zstd đọc chỉ 0.96s (nhanh hơn CSV 8.92x).",
    )
    add_bullet(
        doc,
        "Hiện tượng thú vị giữa Float64 và Float32 trên bộ 700 Hz: ",
        "Ở tập 700 Hz, Parquet+Zstd (Float64) đạt 57.36 MB nhỏ hơn bản ép kiểu Float32 (69.89 MB). Nguyên nhân là các giá trị cảm biến trong CSV gốc được làm tròn cố định 6 chữ số thập phân có phân bố giá trị rời rạc lặp cao, giúp bộ mã hóa Dictionary Encoding của Parquet ở Float64 đạt tỷ lệ trùng lặp tốt hơn trước khi chuyển sang biểu diễn nhị phân 32-bit vốn phát sinh thêm các giá trị làm tròn khác nhau.",
    )

    add_heading(doc, "3.3. Chứng minh toán học không làm mất bản chất dữ liệu", level=2)
    add_p(
        doc,
        "Để chứng minh kỹ thuật nén không làm sai lệch bản chất sinh lý, hệ thống thực hiện kiểm chứng trên 100% bản ghi (2,779,776 dòng 32 Hz và 4,255,300 dòng 700 Hz khớp tuyệt đối số dòng) và đối chứng hình thái sóng ECG 700 Hz trong cửa sổ 10 giây trạng thái Stress của đối tượng S2 (7,000 mẫu liên tiếp) bằng các chỉ số chuẩn y sinh: RMSE, PRD% (Percent Root-mean-square Difference), hệ số tương quan Pearson r, và tỷ lệ bảo toàn biên độ đỉnh sóng R-peak:",
        indent=1.0,
    )

    ecg_c = fid["ecg_700hz_morphology_contrast"]
    ecg_rows = []
    name_map = {
        "parquet_zstd_700hz_f64": "Parquet + Zstd 700 Hz (Float64 — Lossless)",
        "parquet_zstd_700hz_opt_f32": "Parquet + Zstd 700 Hz (Int8/Float32 Opt)",
        "lossy_downsample_32hz_mean": "Đối chứng: Giảm tần số thô 32 Hz (mean)",
        "lossy_downsample_4hz_mean": "Đối chứng: Giảm tần số thô 4 Hz (mean)",
    }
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
        ["Phương pháp nén / Giảm dữ liệu", "RMSE", "PRD (%)", "Pearson r", "Bảo toàn đỉnh ECG", "KS p-value"],
        ecg_rows,
        col_widths=[5.6, 2.2, 2.0, 2.0, 2.4, 1.8],
    )

    add_figure(doc, FIG_DIR / "fig3_ecg_fidelity.png", "Hình 3.2. Đối chứng sóng ECG 700 Hz (S2 Stress): Parquet+Zstd giữ nguyên 100% đỉnh R-peak trong khi Downsample 4 Hz làm mất 79.3% biên độ.")

    add_p(
        doc,
        "Kết quả chứng minh rõ ràng: phương pháp giảm tần số thô 700 Hz -> 4 Hz (tính trung bình) làm sai lệch nghiêm trọng bản chất sóng nhịp tim (PRD = 93.22%, tương quan r tụt xuống 0.3619, mất 79.31% chiều cao đỉnh QRS). Ngược lại, kỹ thuật nén cột Parquet + Zstd bảo toàn 100.00% đỉnh sóng (RMSE = 0.0, PRD = 0.0%, r = 1.0000, KS p-value = 1.0) trong khi vẫn cắt giảm 84.7% dung lượng lưu trữ.",
        indent=1.0,
    )

    # ==========================================================
    # CHƯƠNG 4: KỸ THUẬT XỬ LÝ SONG SONG BẰNG HADOOP & APACHE SPARK
    # ==========================================================
    add_heading(doc, "CHƯƠNG 4. KỸ THUẬT XỬ LÝ SONG SONG BẰNG HADOOP VÀ APACHE SPARK", level=1)

    add_heading(doc, "4.1. Pipeline trích xuất đặc trưng cửa sổ trượt song song (Silver -> Gold)", level=2)
    add_p(
        doc,
        "Trên cụm 2 Spark Workers (4 Cores, 4 GB RAM), script spark_etl_sliding_window.py đọc bảng Silver phân vùng theo subject_id (2,779,776 bản ghi), lọc 4 trạng thái sinh lý hợp lệ (Baseline, Stress, Amusement, Meditation -> 1,438,655 bản ghi sạch), dùng Broadcast Join ghép bảng nhân khẩu học 15 đối tượng (tuổi, giới tính, BMI), sau đó thực thi thuật toán Sliding Window 60 giây / bước trượt 10 giây hoàn toàn bằng Spark SQL thuần (explode(sequence(min_w, max_w)) + HashAggregate song song) để sinh ra 4,494 vector đặc trưng đa cảm biến trong 15.46 giây.",
        indent=1.0,
    )

    add_heading(doc, "4.2. Thực nghiệm đánh giá song song & tinh chỉnh Shuffle Partitions", level=2)
    add_p(
        doc,
        "Cùng một tác vụ Sliding Window 60s/10s nặng trên 15 đối tượng (2.78 triệu bản ghi) được đo đối chứng giữa Python/Pandas tuần tự 1 luồng và cụm Apache Spark (1, 2, 4 cores, kèm đường cong tinh chỉnh spark.sql.shuffle.partitions từ 4 đến 32):",
        indent=1.0,
    )

    sc_rows = []
    for r in pb["strong_scaling"]:
        sc_rows.append([
            r["engine"],
            str(r["cores"]),
            f"{r['elapsed_sec']:.3f}s",
            f"{r['speedup_vs_pandas']:.2f}x",
            f"{r['windows']:,}",
        ])
    best_sh = min(pb["shuffle_partitions_tuning"], key=lambda x: x["elapsed_sec"])
    warm_sp = pb["strong_scaling"][0]["elapsed_sec"] / best_sh["elapsed_sec"]
    sc_rows.append([
        f"Apache Spark (4 Cores, Warm, shuffle.partitions={best_sh['shuffle_partitions']})",
        "4",
        f"{best_sh['elapsed_sec']:.3f}s",
        f"{warm_sp:.2f}x",
        f"{best_sh['windows']:,}",
    ])
    add_styled_table(
        doc,
        ["Cấu hình thực thi", "Số Core", "Thời gian", "Tăng tốc vs Pandas", "Số cửa sổ Gold"],
        sc_rows,
        col_widths=[6.8, 1.8, 2.2, 2.8, 2.4],
    )

    add_figure(doc, FIG_DIR / "fig4_parallel_scaling.png", "Hình 4.1. So sánh hiệu năng Pandas tuần tự vs Apache Spark và đường cong chữ U tinh chỉnh shuffle.partitions.")

    add_p(
        doc,
        "Phân tích theo Định luật Amdahl: Ở lượt chạy đầu tiên (Cold JVM), chi phí khởi tạo container và truyền dữ liệu qua mạng Docker giữa 2 Worker làm cấu hình 4 cores (6.21s) cao hơn nhẹ so với 1 core (4.54s) trên tệp Parquet nén nhỏ 79.8 MB. Tuy nhiên, khi JVM đã nóng (Warm) và tối ưu tham số spark.sql.shuffle.partitions = 16 (gấp 4 lần số core), 4 cores hoàn tất toàn bộ 4,494 cửa sổ trượt chỉ trong 0.783 giây — nhanh hơn Pandas tuần tự (10.35s) tới 13.2 lần! Khi tăng tiếp lên 32 partitions, thời gian tăng nhẹ lên 0.854s do chi phí lập lịch nhiều task quá nhỏ (hình thành đường cong chữ U kinh điển của Big Data).",
        indent=1.0,
    )

    add_heading(doc, "4.3. Ba kỹ thuật tối ưu thực thi song song trên Apache Spark", level=2)
    pp, cc, jn = pb["partition_pruning"], pb["caching"], pb["join_optimization"]
    add_styled_table(
        doc,
        ["Kỹ thuật tối ưu Spark", "Kịch bản kiểm thử", "Chưa tối ưu", "Đã tối ưu", "Tăng tốc"],
        [
            ["Partition Pruning", "Lọc dữ liệu đối tượng S2 (partitionBy subject_id)", f"{pp['unpartitioned_sec']:.3f}s (15/15 người)", f"{pp['partitioned_sec']:.3f}s (1/15 người)", f"{pp['speedup_x']:.2f}x"],
            ["In-Memory Caching", "4 truy vấn tổng hợp lặp (persist MEMORY_AND_DISK)", f"{cc['no_cache_4queries_sec']:.3f}s (đọc lại HDFS)", f"{cc['cached_warm_4queries_sec']:.3f}s (đọc RAM)", f"{cc['warm_speedup_x']:.2f}x"],
            ["BroadcastHashJoin", "Ghép 2.78M dòng với bảng metadata 15 người", f"{jn['sort_merge_shuffle_sec']:.3f}s (SortMergeJoin)", f"{jn['broadcast_hash_sec']:.3f}s (0 Shuffle)", f"{jn['speedup_x']:.2f}x"],
        ],
        col_widths=[3.2, 5.0, 2.8, 2.9, 2.1],
    )
    add_figure(doc, FIG_DIR / "fig5_spark_optimizations.png", "Hình 4.2. So sánh thời gian thực thi trước và sau khi áp dụng 3 kỹ thuật tối ưu song song trên Apache Spark.")

    add_heading(doc, "4.4. Trích xuất Catalyst Execution Plan & Kiểm thử chịu lỗi Hadoop HDFS", level=2)
    add_p(
        doc,
        "Trích xuất kế hoạch thực thi vật lý bằng lệnh df.explain('formatted') xác nhận Spark Catalyst Optimizer tự động kích hoạt đồng thời 4 cơ chế tối ưu: PartitionFilters (chỉ đọc thư mục subject_id=S2), PushedFilters (đẩy bộ lọc label=2 xuống tầng Parquet), ReadSchema (Column Pruning — chỉ đọc 4/19 cột cần thiết) và BroadcastHashJoin (nhân bản bảng metadata 695 bytes tới 2 Worker tránh Shuffle):",
        indent=1.0,
    )
    add_code_block(
        doc,
        """(1) Scan parquet
Output [4]: [time_sec#1, w_eda#5, c_ecg#10, subject_id#18]
PartitionFilters: [isnotnull(subject_id#18), (subject_id#18 = S2)]
PushedFilters: [IsNotNull(label), EqualTo(label,2)]
ReadSchema: struct<time_sec:float,label:tinyint,w_eda:float,c_ecg:float>

(2) BroadcastHashJoin [subject_id#18], [subject_id#38], LeftOuter, BuildRight""",
    )

    add_p(
        doc,
        "Song song với tối ưu Spark, nhóm thực hiện kiểm thử khả năng chịu lỗi (Fault Tolerance) của Hadoop HDFS (scripts/test_fault_tolerance.ps1) bằng cách tắt đột ngột container wesad-datanode2 khi cụm đang hoạt động:",
        indent=1.0,
    )
    add_styled_table(
        doc,
        ["Bước", "Hành động mô phỏng", "Trạng thái HDFS", "Kết quả xác minh Spark"],
        [
            ["1", "Kiểm tra cụm ban đầu", "Live datanodes (2) — HEALTHY", "Sẵn sàng (Replication = 2)"],
            ["2", "docker stop wesad-datanode2", "Live datanodes (1) — Mất 1 node", "Block tự định tuyến sang bản sao trên datanode1"],
            ["3", "Chạy Spark đọc 32 Hz + 700 Hz", "Hoạt động liên tục không gián đoạn", "PASS: 2,779,776 + 4,255,300 = 7,035,076 dòng (0% Data Loss)"],
            ["4", "docker start wesad-datanode2", "Live datanodes (2) — Tự phục hồi", "HDFS tự đồng bộ lại trạng thái đầy đủ"],
        ],
        col_widths=[1.3, 4.3, 4.5, 5.9],
    )

    # ==========================================================
    # CHƯƠNG 5: KIỂM CHỨNG ỨNG DỤNG & TRỰC QUAN HÓA WEB DASHBOARD
    # ==========================================================
    add_heading(doc, "CHƯƠNG 5. KIỂM CHỨNG DOWNSTREAM (SPARK MLLIB) VÀ ỨNG DỤNG WEB", level=1)

    add_heading(doc, "5.1. Kiểm chứng chất lượng mô hình trước và sau nén (Subject-Aware Split)", level=2)
    r0, r1 = ml["downstream_fidelity_comparison"]
    d = ml["fidelity_delta"]
    sp_ml = r0["elapsed_sec"] / max(r1["elapsed_sec"], 0.01)
    add_p(
        doc,
        f"Để khẳng định cuối cùng rằng việc nén dữ liệu không ảnh hưởng tới bài toán phân tích ứng dụng, cùng một mô hình Spark MLlib Random Forest (60 cây, chia tập nghiêm ngặt Subject-Aware Split: 12 đối tượng Train S2–S14, 3 đối tượng Test hoàn toàn chưa thấy S15–S17 nhằm tránh rò rỉ dữ liệu giữa các cửa sổ trượt) được huấn luyện trên hai nguồn dữ liệu. Kết quả cho thấy phiên bản đã nén Parquet+Zstd chạy nhanh hơn {sp_ml:.2f} lần ({r1['elapsed_sec']}s vs {r0['elapsed_sec']}s) trong khi Accuracy đạt {r1['accuracy']*100:.2f}% và F1-Score đạt {r1['f1_score']*100:.2f}% (tương đương và thậm chí nhỉnh nhẹ hơn CSV gốc 0.46% F1). Ngoài ra, thuật toán phân cụm không giám sát Spark MLlib K-Means (k=3) đạt hệ số Silhouette = {ml['kmeans_clustering']['silhouette_score']}.",
        indent=1.0,
    )
    add_styled_table(
        doc,
        ["Nguồn dữ liệu đầu vào", "Cửa sổ Train", "Cửa sổ Test", "Accuracy", "F1-Score", "ROC-AUC", "Thời gian"],
        [
            [r0["source"], f"{r0['train_windows']:,}", f"{r0['test_windows']:,}", f"{r0['accuracy']*100:.2f}%", f"{r0['f1_score']*100:.2f}%", f"{r0['roc_auc']:.4f}", f"{r0['elapsed_sec']:.2f}s"],
            [r1["source"], f"{r1['train_windows']:,}", f"{r1['test_windows']:,}", f"{r1['accuracy']*100:.2f}%", f"{r1['f1_score']*100:.2f}%", f"{r1['roc_auc']:.4f}", f"{r1['elapsed_sec']:.2f}s"],
        ],
        col_widths=[4.8, 1.9, 1.9, 1.9, 1.9, 1.8, 1.8],
    )
    add_figure(doc, FIG_DIR / "fig6_ml_validation.png", "Hình 5.1. Đối chứng chất lượng mô hình ML trước/sau nén (trái) và Top 8 đặc trưng cảm biến cổ tay quan trọng nhất (phải).")

    add_heading(doc, "5.2. Ứng dụng Web trực quan hóa & Giám sát Stress (Streamlit :8501)", level=2)
    add_p(
        doc,
        "Nhóm phát triển giao diện web tối giản chuyên dụng cho phân tích dữ liệu (WESAD Big Data Studio tại http://localhost:8501) với 5 phân hệ tương tác trực tiếp phục vụ demo trước giảng viên:",
        indent=1.0,
    )
    add_bullet(doc, "Phân hệ 1 — Nén bảo toàn dữ liệu: ", "Kính hiển vi sóng ECG 700 Hz cho phép kéo thanh trượt chọn tần số đối chứng (4 Hz -> 700 Hz) tính trực tiếp PRD%, Pearson r và % đỉnh R-peak bị mất ngay trên sóng thật; kèm bản đồ hiệu quả Pareto.")
    add_bullet(doc, "Phân hệ 2 — Xử lý song song: ", "Biểu đồ Pandas vs Spark (13.2x), đường cong chữ U Shuffle Partitions, so sánh 3 kỹ thuật tối ưu, bảng kiểm thử chịu lỗi HDFS và trình xem trực tiếp Spark Catalyst Execution Plans.")
    add_bullet(doc, "Phân hệ 3 — Hạ tầng & WebHDFS Sống: ", "Gọi REST API trực tiếp từ NameNode (:9870) và Spark Master (:8080) hiển thị DataNodes, Spark Workers, lịch sử Spark Jobs và trình duyệt soi phân bố từng Block vật lý trên 2 DataNodes.")
    add_bullet(doc, "Phân hệ 4 — Kiểm chứng ML & WESAD: ", "Bảng đối chứng ML trước/sau nén, phân cụm K-Means chiếu PCA 2D và chuỗi thời gian đa kênh 1 Hz của 15 đối tượng.")
    add_bullet(doc, "Phân hệ 5 — Giám sát & Phát lại Stress: ", "Phát lại luồng cảm biến của đối tượng Test chưa từng huấn luyện (S15, S16, S17) đối chiếu đường xác suất dự đoán với vùng Stress thực tế, kèm bộ mô phỏng 6 thông số Empatica E4 thời gian thực.")

    # ==========================================================
    # CHƯƠNG 6: PHÂN CÔNG NHÓM & KẾT LUẬN
    # ==========================================================
    add_heading(doc, "CHƯƠNG 6. PHÂN CÔNG NHÓM VÀ KẾT LUẬN", level=1)

    add_heading(doc, "6.1. Bảng phân công phối hợp làm việc nhóm", level=2)
    add_styled_table(
        doc,
        ["Thành viên", "MSSV", "Phạm vi thực hiện GĐ2", "Tỷ trọng"],
        [
            ["Đào Thanh Trọng", "2001230991", "Dựng cụm Docker Hadoop/Spark; trích xuất 7.03M dòng WESAD; triển khai benchmark 5 định dạng nén, kiểm chứng toán học bảo toàn sóng 700 Hz & test chịu lỗi HDFS.", "34%"],
            ["Lê Cường Quốc", "2001230739", "Xây dựng Spark Parallel ETL (Sliding Window 60s/10s), 5 thực nghiệm xử lý song song (Scaling, Pruning, Caching, Broadcast Join, Shuffle), Catalyst Plans & kiểm chứng Spark MLlib.", "33%"],
            ["Võ Nguyễn Khánh Quỳnh", "2001230750", "Thiết kế & hoàn thiện ứng dụng Web Dashboard 5 phân hệ (tích hợp WebHDFS/Spark API & Kính hiển vi ECG 700 Hz); biên soạn Báo cáo Word, Slide thuyết trình và kịch bản Demo.", "33%"],
        ],
        col_widths=[3.6, 2.5, 8.2, 1.7],
    )

    add_heading(doc, "6.2. Kết luận và hướng phát triển", level=2)
    add_p(
        doc,
        "Đồ án đã hoàn thành trọn vẹn hai yêu cầu kỹ thuật cốt lõi của môn Dữ liệu lớn trên tập dữ liệu thật WESAD (16.43 GB / 7.03 triệu dòng): (1) chứng minh nén hướng cột Parquet + Zstd giảm tới 84.7% dung lượng (6.52x) mà bảo toàn 100% hình thái sóng 700 Hz (RMSE = 0.0, PRD = 0.0%, r = 1.0) vượt trội hoàn toàn so với nén dòng Gzip không splittable và downsampling thô 4 Hz; (2) chứng minh hiệu quả xử lý song song của cụm Hadoop HDFS + Apache Spark tăng tốc tới 13.2x so với Pandas đơn luồng, tối ưu Partition Pruning (3.21x), Caching (3.92x), Broadcast Join (1.92x) và chịu lỗi mất DataNode với 0% mất mát dữ liệu. Hướng mở rộng tiếp theo là tích hợp Apache Kafka + Spark Structured Streaming để xử lý tín hiệu đeo tay thời gian thực theo luồng liên tục.",
        indent=1.0,
    )

    out_docx = DOC_DIR / "BaoCao_GD2_BigData_WESAD.docx"
    doc.save(out_docx)
    print(f"[OK] Saved complete Word report -> {out_docx} ({out_docx.stat().st_size / 1024:.1f} KB)")


def main():
    comp = load_json("compression_benchmark.json")
    fid = load_json("fidelity_report.json")
    pb = load_json("parallel_benchmark.json")
    eda = load_json("eda_summary.json")
    ml = load_json("ml_validation.json")
    ing = load_json("ingestion_summary.json")

    generate_figures(comp, fid, pb, ml)
    build_word_report(comp, fid, pb, eda, ml, ing)


if __name__ == "__main__":
    main()

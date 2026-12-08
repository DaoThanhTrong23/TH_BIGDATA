import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import requests
import streamlit as st

st.set_page_config(
    page_title="WESAD Big Data — HDFS & Spark",
    layout="wide",
    initial_sidebar_state="collapsed",
)

WEBHDFS_URL = os.getenv("WEBHDFS_URL", "http://namenode:9870")
SPARK_UI_URL = os.getenv("SPARK_MASTER_UI", "http://spark-master:8080")
OUTPUT_DIR = Path(os.getenv("OUTPUT_DIR", "/opt/workspace/output"))

# ============================================================
# LUCIDE SVG ICONS (PLAIN MONOCHROME VECTOR ICONS)
# ============================================================
LUCIDE = {
    "database": '<ellipse cx="12" cy="5" rx="9" ry="3"/><path d="M3 5V19A9 3 0 0 0 21 19V5"/><path d="M3 12A9 3 0 0 0 21 12"/>',
    "cpu": '<rect width="16" height="16" x="4" y="4" rx="2"/><rect width="6" height="6" x="9" y="9" rx="1"/><path d="M15 2v2M15 20v2M2 15h2M2 9h2M20 15h2M20 9h2M9 2v2M9 20v2"/>',
    "layers": '<path d="m12.83 2.18a2 2 0 0 0-1.66 0L2.6 6.08a1 1 0 0 0 0 1.83l8.58 3.91a2 2 0 0 0 1.66 0l8.58-3.9a1 1 0 0 0 0-1.83Z"/><path d="m22 17.65-9.17 4.16a2 2 0 0 1-1.66 0L2 17.65"/><path d="m22 12.65-9.17 4.16a2 2 0 0 1-1.66 0L2 12.65"/>',
    "activity": '<path d="M22 12h-2.48a2 2 0 0 0-1.93 1.46l-2.35 8.36a.25.25 0 0 1-.48 0L9.24 2.18a.25.25 0 0 0-.48 0l-2.35 8.36A2 2 0 0 1 4.49 12H2"/>',
    "server": '<rect width="20" height="8" x="2" y="2" rx="2" ry="2"/><rect width="20" height="8" x="2" y="14" rx="2" ry="2"/><line x1="6" x2="6.01" y1="6" y2="6"/><line x1="6" x2="6.01" y1="18" y2="18"/>',
    "shield": '<path d="M20 13c0 5-3.5 7.5-7.66 8.95a1 1 0 0 1-.67-.01C7.5 20.5 4 18 4 13V6a1 1 0 0 1 1-1c2 0 4.5-1.2 6.24-2.72a1.17 1.17 0 0 1 1.52 0C14.51 3.81 17 5 19 5a1 1 0 0 1 1 1z"/><path d="m9 12 2 2 4-4"/>',
    "terminal": '<polyline points="4 17 10 11 4 5"/><line x1="12" x2="20" y1="19" y2="19"/>',
    "folder": '<path d="M20 20a2 2 0 0 0 2-2V8a2 2 0 0 0-2-2h-7.9a2 2 0 0 1-1.69-.9L9.6 3.9A2 2 0 0 0 7.93 3H4a2 2 0 0 0-2 2v13a2 2 0 0 0 2 2Z"/>',
}


def svg(name: str, size: int = 16, color: str = "#111111") -> str:
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{size}" height="{size}" '
        f'viewBox="0 0 24 24" fill="none" stroke="{color}" stroke-width="1.75" '
        f'stroke-linecap="round" stroke-linejoin="round" style="vertical-align:-2px;margin-right:6px;">'
        f'{LUCIDE.get(name, LUCIDE["activity"])}</svg>'
    )


def metric_strip(items: list[tuple[str, str, str]]):
    """Minimal typographic metric row separated by subtle hairlines — no cards, no colored boxes."""
    cols_html = []
    for idx, (label, val, sub) in enumerate(items):
        border = "border-left:1px solid #E5E5E5;padding-left:20px;" if idx > 0 else ""
        cols_html.append(
            f'<div style="flex:1;{border}">'
            f'<div style="font-size:11.5px;font-weight:600;color:#737373;text-transform:uppercase;letter-spacing:0.04em;">{label}</div>'
            f'<div style="font-size:26px;font-weight:700;color:#111111;margin:4px 0 2px 0;font-variant-numeric:tabular-nums;">{val}</div>'
            f'<div style="font-size:12px;color:#525252;">{sub}</div>'
            f'</div>'
        )
    st.markdown(
        f'<div style="display:flex;gap:20px;padding:16px 0;border-top:1px solid #E5E5E5;border-bottom:1px solid #E5E5E5;margin:10px 0 20px 0;">'
        f'{"".join(cols_html)}</div>',
        unsafe_allow_html=True,
    )


def clean_chart(fig: go.Figure, height: int = 380, show_legend: bool = True) -> go.Figure:
    fig.update_layout(
        height=height,
        font=dict(family="-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif", size=12, color="#171717"),
        paper_bgcolor="#FFFFFF",
        plot_bgcolor="#FFFFFF",
        margin=dict(l=16, r=16, t=46, b=76 if show_legend else 34),
        title=dict(font=dict(size=14, color="#111111"), x=0.0, y=0.98, xanchor="left", yanchor="top"),
        showlegend=show_legend,
        legend=dict(
            orientation="h",
            yanchor="top",
            y=-0.20,
            xanchor="left",
            x=0.0,
            title_text="",
            font=dict(size=11.5, color="#404040"),
            bgcolor="#FFFFFF",
        ),
        hoverlabel=dict(bgcolor="#171717", font_color="#FFFFFF", font_size=12),
    )
    fig.update_xaxes(showgrid=False, linecolor="#D4D4D4", tickfont=dict(color="#525252"), automargin=True)
    fig.update_yaxes(showgrid=True, gridcolor="#F0F0F0", linecolor="#D4D4D4", tickfont=dict(color="#525252"), automargin=True)
    return fig


def short_fmt(name: str) -> str:
    m = {
        "CSV (Uncompressed - Baseline)": "CSV thô",
        "CSV + Gzip (Row Compression)": "CSV + Gzip",
        "CSV + Gzip (Row Compression, Multi-file)": "CSV + Gzip",
        "Parquet + Snappy (Float64)": "Parquet + Snappy",
        "Parquet + Zstd (Float64)": "Parquet + Zstd (F64)",
        "ORC + Zlib (Float64)": "ORC + Zlib",
        "Parquet + Zstd + Schema Opt (Int8/Float32, Partitioned)": "Parquet + Zstd (Opt)",
        "CSV 700Hz (Uncompressed, 6 HDFS Blocks)": "CSV 700Hz thô",
        "CSV 700Hz + Gzip (1 File, NON-Splittable)": "CSV + Gzip (1 part)",
        "Parquet 700Hz + Snappy (Float64)": "Parquet + Snappy",
        "Parquet 700Hz + Zstd (Float64)": "Parquet + Zstd (F64)",
        "Parquet 700Hz + Zstd + Schema Opt (Int8/Float32)": "Parquet + Zstd (Opt)",
    }
    return m.get(name, name)


# ============================================================
# MINIMAL EDITORIAL CSS (PURE WHITE, ZERO CARDS, ZERO TINTED BOXES)
# ============================================================
st.markdown(
    """
    <style>
    #MainMenu, footer, header[data-testid="stHeader"] { visibility: hidden; height: 0; }
    .stApp { background-color: #FFFFFF; color: #111111; }
    .block-container { padding-top: 1rem !important; padding-bottom: 2.5rem !important; max-width: 1320px !important; }

    /* Minimal Top Header Bar */
    .site-header {
        display: flex;
        align-items: baseline;
        justify-content: space-between;
        padding-bottom: 12px;
        border-bottom: 1px solid #E5E5E5;
        margin-bottom: 12px;
    }
    .site-brand { font-size: 17px; font-weight: 700; color: #111111; letter-spacing: -0.02em; }
    .site-meta { font-size: 12.5px; color: #666666; font-variant-numeric: tabular-nums; }
    .site-meta span { margin-left: 16px; }
    .dot-ok { display:inline-block; width:7px; height:7px; border-radius:50%; background:#16A34A; margin-right:5px; vertical-align:1px; }
    .dot-off { display:inline-block; width:7px; height:7px; border-radius:50%; background:#DC2626; margin-right:5px; vertical-align:1px; }

    /* Flat Underline Navigation (No Pill Cards) */
    div[data-testid="stHorizontalBlock"] .stButton > button {
        width: 100%;
        border: none !important;
        border-bottom: 2px solid transparent !important;
        border-radius: 0 !important;
        background: transparent !important;
        color: #666666 !important;
        font-weight: 500 !important;
        font-size: 13.5px !important;
        padding: 0.4rem 0.25rem !important;
        box-shadow: none !important;
    }
    div[data-testid="stHorizontalBlock"] .stButton > button:hover {
        color: #111111 !important;
        border-bottom-color: #D4D4D4 !important;
    }
    div[data-testid="stHorizontalBlock"] .stButton > button[kind="primary"] {
        color: #111111 !important;
        font-weight: 600 !important;
        border-bottom: 2px solid #111111 !important;
        background: transparent !important;
    }

    h1.pg-title {
        font-size: 22px;
        font-weight: 700;
        color: #111111;
        margin: 10px 0 6px 0;
        letter-spacing: -0.02em;
    }
    h3.sub-title {
        font-size: 14.5px;
        font-weight: 600;
        color: #111111;
        margin: 18px 0 8px 0;
    }

    /* Clean Tabs */
    .stTabs [data-baseweb="tab-list"] { gap: 18px; border-bottom: 1px solid #E5E5E5; }
    .stTabs [data-baseweb="tab"] { padding: 8px 2px; color: #666666; font-size: 13.5px; font-weight: 500; }
    .stTabs [aria-selected="true"] { color: #111111 !important; font-weight: 600 !important; border-bottom: 2px solid #111111 !important; }

    /* Flat Tables */
    [data-testid="stDataFrame"] { border: 1px solid #E5E5E5; border-radius: 4px; }
    </style>
    """,
    unsafe_allow_html=True,
)


# ============================================================
# DATA & LIVE CLUSTER FETCHERS
# ============================================================
@st.cache_data(ttl=10)
def load_json(name: str):
    p = OUTPUT_DIR / name
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else None


@st.cache_data(ttl=30)
def load_parquet(name: str):
    p = OUTPUT_DIR / name
    return pd.read_parquet(p) if p.exists() else None


def fetch_cluster():
    hdfs = {"online": False, "live_nodes": 0, "blocks": 0, "used_gb": 0.0, "nodes": []}
    spark = {"online": False, "workers": [], "cores": 0, "memory_mb": 0, "apps": []}
    try:
        r = requests.get(f"{WEBHDFS_URL}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState", timeout=2)
        b = r.json()["beans"][0]
        hdfs["online"] = True
        hdfs["live_nodes"] = int(b.get("NumLiveDataNodes", 0))
        hdfs["blocks"] = int(b.get("BlocksTotal", 0))
        hdfs["used_gb"] = round(b.get("CapacityUsed", 0) / (1024 ** 3), 2)

        r2 = requests.get(f"{WEBHDFS_URL}/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo", timeout=2)
        live_map = json.loads(r2.json()["beans"][0].get("LiveNodes", "{}"))
        for k, v in live_map.items():
            hdfs["nodes"].append({
                "Node": k.split(":")[0],
                "Địa chỉ": v.get("infoAddr", ""),
                "Đã dùng (MB)": round(v.get("usedSpace", 0) / (1024 ** 2), 1),
                "Blocks": v.get("numBlocks", 0),
                "Trạng thái": v.get("adminState", "In Service"),
            })
    except Exception:
        pass
    try:
        r = requests.get(f"{SPARK_UI_URL}/json/", timeout=2)
        d = r.json()
        spark["online"] = True
        spark["workers"] = d.get("workers", [])
        spark["cores"] = int(d.get("cores", 0))
        spark["memory_mb"] = int(d.get("memory", 0))
        spark["apps"] = d.get("completedapps", [])
    except Exception:
        pass
    return hdfs, spark


def list_webhdfs(path: str) -> list[dict]:
    try:
        r = requests.get(f"{WEBHDFS_URL}/webhdfs/v1{path}?op=LISTSTATUS", timeout=3)
        if r.status_code == 200:
            out = []
            for it in r.json().get("FileStatuses", {}).get("FileStatus", []):
                out.append({
                    "Tên": it["pathSuffix"],
                    "Loại": it["type"],
                    "MB": round(it["length"] / (1024 ** 2), 2),
                    "Repl": it["replication"],
                    "Block (MB)": round(it["blockSize"] / (1024 ** 2), 1) if it["blockSize"] else 0,
                    "full_path": f"{path.rstrip('/')}/{it['pathSuffix']}",
                })
            return out
    except Exception:
        pass
    return []


def list_hdfs_blocks(file_path: str) -> list[dict]:
    try:
        r = requests.get(f"{WEBHDFS_URL}/webhdfs/v1{file_path}?op=GETFILEBLOCKLOCATIONS", timeout=3)
        if r.status_code == 200:
            return [
                {
                    "Block": i,
                    "Offset (MB)": round(b["offset"] / (1024 ** 2), 1),
                    "Size (MB)": round(b["length"] / (1024 ** 2), 2),
                    "DataNodes": ", ".join(b.get("hosts", [])),
                    "Replicas": len(b.get("hosts", [])),
                }
                for i, b in enumerate(r.json().get("BlockLocations", {}).get("BlockLocation", []))
            ]
    except Exception:
        pass
    return []


# ============================================================
# HEADER & NAVIGATION
# ============================================================
hdfs_st, spark_st = fetch_cluster()

st.markdown(
    f"""
    <div class="site-header">
        <div class="site-brand">{svg("activity", 17, "#111111")}WESAD Big Data</div>
        <div class="site-meta">
            <span><i class="{'dot-ok' if hdfs_st['online'] else 'dot-off'}"></i>HDFS {hdfs_st['live_nodes']} DataNodes ({hdfs_st['blocks']} blocks)</span>
            <span><i class="{'dot-ok' if spark_st['online'] else 'dot-off'}"></i>Spark {len(spark_st['workers'])} Workers ({spark_st['cores']} cores)</span>
            <span>7,035,076 bản ghi</span>
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)

NAV = [
    ("compression", "Nén bảo toàn dữ liệu"),
    ("parallel", "Xử lý song song"),
    ("cluster", "HDFS & Cụm sống"),
    ("validation", "Kiểm chứng ML & WESAD"),
    ("monitor", "Giám sát Stress"),
]
if "nav" not in st.session_state:
    st.session_state.nav = "compression"

cols_nav = st.columns(len(NAV))
for c, (k, lbl) in zip(cols_nav, NAV):
    with c:
        if st.button(lbl, key=f"nv_{k}", type="primary" if st.session_state.nav == k else "secondary", use_container_width=True):
            st.session_state.nav = k
            st.rerun()

page = st.session_state.nav


# ============================================================
# 1. NÉN BẢO TOÀN DỮ LIỆU
# ============================================================
if page == "compression":
    st.markdown(f'<h1 class="pg-title">{svg("layers", 19)}Nén lưu trữ không làm mất bản chất dữ liệu</h1>', unsafe_allow_html=True)

    comp = load_json("compression_benchmark.json")
    fid = load_json("fidelity_report.json")
    wave = load_parquet("waveform_compare_s2.parquet")
    if not comp or not fid:
        st.stop()

    df32 = pd.DataFrame(comp["dataset_32hz"])
    df700 = pd.DataFrame(comp["dataset_700hz"])
    best700 = df700.loc[df700["compression_ratio"].idxmax()]
    ecg_z = fid["ecg_700hz_morphology_contrast"]["parquet_zstd_700hz_f64"]
    ecg_4 = fid["ecg_700hz_morphology_contrast"]["lossy_downsample_4hz_mean"]

    metric_strip([
        ("Tỷ lệ nén (700 Hz)", f"{best700['compression_ratio']}x", f"374.2 MB → {best700['logical_mb']} MB (-{best700['space_saving_pct']}%)"),
        ("Đọc Parquet + Zstd", f"{best700['read_agg_sec']}s", f"Nhanh hơn {best700['read_speedup_x']}x so với CSV"),
        ("Sai số Parquet + Zstd", f"{ecg_z['rmse']:.1f}", f"PRD 0.0% · Pearson r = {ecg_z['pearson_r']:.4f}"),
        ("Downsample thô 4 Hz", f"PRD {ecg_4['prd_pct']:.1f}%", f"Chỉ còn {ecg_4['peak_to_peak_retention_pct']:.1f}% biên độ đỉnh ECG"),
    ])

    t1, t2, t3 = st.tabs(["Sóng ECG 700 Hz (Đối chứng trực tiếp)", "So sánh Codec (700 Hz)", "15 Đối tượng 32 Hz & Kiểm chứng kênh"])

    with t1:
        if wave is not None:
            c_a, c_b, c_c = st.columns([1.3, 1.3, 0.9])
            with c_a:
                sim_hz = st.select_slider("Tần số giảm mẫu đối chứng (Hz):", [4, 8, 16, 32, 64, 100, 175, 350, 700], value=4)
            with c_b:
                win = st.slider("Khoảng thời gian (giây):", 0.0, float(wave["time_sec"].max()), (1.0, 4.0), step=0.5)
            with c_c:
                st.write("")
                show_err = st.checkbox("Tô vùng sai số", value=True)

            raw_s = wave["ecg_raw_700hz"].values
            zstd_s = wave["ecg_parquet_zstd_opt_700hz"].values
            t_s = wave["time_sec"].values

            fac = max(1, int(round(700 / sim_hz)))
            nt = (len(raw_s) // fac) * fac
            if fac == 1:
                lossy_s = raw_s.copy()
            else:
                lossy_s = np.repeat(raw_s[:nt].reshape(-1, fac).mean(axis=1), fac)
                if len(lossy_s) < len(raw_s):
                    lossy_s = np.pad(lossy_s, (0, len(raw_s) - len(lossy_s)), mode="edge")

            rmse_l = float(np.sqrt(np.mean((raw_s - lossy_s) ** 2)))
            prd_l = (rmse_l / float(np.sqrt(np.mean(raw_s ** 2)))) * 100.0
            r_l = float(np.corrcoef(raw_s, lossy_s)[0, 1]) if np.std(lossy_s) > 1e-12 else 0.0
            ptp_l = (float(np.ptp(lossy_s)) / float(np.ptp(raw_s))) * 100.0

            metric_strip([
                (f"PRD ({sim_hz} Hz)", f"{prd_l:.2f}%", "Parquet+Zstd 700 Hz: 0.00%"),
                (f"Pearson r ({sim_hz} Hz)", f"{r_l:.4f}", "Parquet+Zstd 700 Hz: 1.0000"),
                ("Bảo toàn đỉnh R-peak", f"{ptp_l:.1f}%", "Parquet+Zstd 700 Hz: 100.0%"),
                ("Mẫu bị mất / 7,000", f"{len(raw_s) - len(raw_s)//fac:,}", "Parquet+Zstd: 0 mẫu"),
            ])

            m = (t_s >= win[0]) & (t_s <= win[1])
            fig_w = go.Figure()
            if show_err and fac > 1:
                fig_w.add_trace(go.Scatter(
                    x=np.concatenate([t_s[m], t_s[m][::-1]]),
                    y=np.concatenate([raw_s[m], lossy_s[m][::-1]]),
                    fill="toself", fillcolor="rgba(185, 28, 28, 0.09)",
                    line=dict(width=0), name="Sai số mất mát", hoverinfo="skip",
                ))
            fig_w.add_trace(go.Scatter(x=t_s[m], y=raw_s[m], name="ECG gốc 700 Hz (374.2 MB)", line=dict(color="#111111", width=2.0)))
            fig_w.add_trace(go.Scatter(x=t_s[m], y=zstd_s[m], name="Parquet+Zstd 700 Hz (57.4 MB)", line=dict(color="#15803D", width=1.6, dash="dot")))
            fig_w.add_trace(go.Scatter(x=t_s[m], y=lossy_s[m], name=f"Downsample {sim_hz} Hz (PRD {prd_l:.1f}%)", line=dict(color="#B91C1C", width=1.7)))
            fig_w.update_layout(title=f"Sóng ECG 700 Hz (S2 Stress) — Đối chứng {sim_hz} Hz", xaxis_title="Thời gian (giây)", yaxis_title="ECG (mV)")
            st.plotly_chart(clean_chart(fig_w, height=430, show_legend=True), use_container_width=True)

    with t2:
        c1, c2 = st.columns(2)
        lbl7 = [short_fmt(x) for x in df700["name"]]
        col7 = ["#111111" if "Zstd (Float64)" in x else ("#B91C1C" if "Gzip" in x else "#D4D4D4") for x in df700["name"]]
        with c1:
            fig_sz = go.Figure(go.Bar(
                x=lbl7, y=df700["logical_mb"], marker_color=col7,
                text=[f"{v:.1f} MB" for v in df700["logical_mb"]], textposition="outside",
            ))
            fig_sz.update_layout(title="Dung lượng HDFS (MB) — Raw 700 Hz (4.25M dòng)", yaxis_title="MB")
            fig_sz.update_yaxes(range=[0, df700["logical_mb"].max() * 1.18])
            st.plotly_chart(clean_chart(fig_sz, height=370, show_legend=False), use_container_width=True)

        with c2:
            pos_map = {
                "CSV 700Hz thô": "top left",
                "CSV + Gzip (1 part)": "middle right",
                "Parquet + Snappy": "middle right",
                "Parquet + Zstd (F64)": "bottom center",
                "Parquet + Zstd (Opt)": "top center",
            }
            fig_p = go.Figure()
            fig_p.add_shape(type="rect", x0=30, y0=0.2, x1=102, y1=1.7, line=dict(color="#525252", width=1, dash="dot"))
            for _, r in df700.iterrows():
                sn = short_fmt(r["name"])
                c = "#111111" if "Zstd (Float64)" in r["name"] else ("#B91C1C" if not r["splittable"] else "#737373")
                fig_p.add_trace(go.Scatter(
                    x=[r["logical_mb"]], y=[r["read_agg_sec"]], mode="markers+text",
                    marker=dict(size=r["input_partitions"] * 4.5 + 10, color=c),
                    text=[f"{sn} ({r['input_partitions']}p)"],
                    textposition=pos_map.get(sn, "top center"),
                    textfont=dict(size=11, color="#171717"),
                ))
            fig_p.update_layout(title="Pareto: Dung lượng (MB) vs Thời gian đọc (giây)", xaxis_title="Dung lượng (MB)", yaxis_title="Thời gian đọc (s)")
            fig_p.update_xaxes(range=[10, 420])
            fig_p.update_yaxes(range=[0, 7.8])
            st.plotly_chart(clean_chart(fig_p, height=370, show_legend=False), use_container_width=True)

        st.dataframe(
            df700[["name", "logical_mb", "compression_ratio", "space_saving_pct", "write_sec", "read_agg_sec", "input_partitions", "splittable"]],
            use_container_width=True, hide_index=True,
        )

    with t3:
        c1, c2 = st.columns(2)
        lbl32 = [short_fmt(x) for x in df32["name"]]
        col32 = ["#111111" if "Zstd" in x else ("#B91C1C" if "Gzip" in x else "#D4D4D4") for x in df32["name"]]
        with c1:
            fig32 = go.Figure(go.Bar(x=lbl32, y=df32["logical_mb"], marker_color=col32, text=[f"{v:.1f}" for v in df32["logical_mb"]], textposition="outside"))
            fig32.update_layout(title="Dung lượng HDFS (MB) — 32 Hz (2.78M dòng)", yaxis_title="MB")
            fig32.update_yaxes(range=[0, df32["logical_mb"].max() * 1.18])
            st.plotly_chart(clean_chart(fig32, height=360, show_legend=False), use_container_width=True)
        with c2:
            fig32r = go.Figure(go.Bar(x=lbl32, y=df32["read_agg_sec"], marker_color=col32, text=[f"{v:.2f}s" for v in df32["read_agg_sec"]], textposition="outside"))
            fig32r.update_layout(title="Thời gian đọc + GroupBy (giây) — 32 Hz", yaxis_title="Giây")
            fig32r.update_yaxes(range=[0, df32["read_agg_sec"].max() * 1.18])
            st.plotly_chart(clean_chart(fig32r, height=360, show_legend=False), use_container_width=True)

        st.markdown('<h3 class="sub-title">Sai số kiểm chứng từng kênh cảm biến (Parquet+Zstd Opt vs CSV gốc)</h3>', unsafe_allow_html=True)
        ch_df = pd.DataFrame([{"Kênh": k, **v} for k, v in fid["channel_fidelity_schema_opt"].items()])
        st.dataframe(ch_df[["Kênh", "max_abs_error", "rmse", "prd_pct", "pearson_r", "mean_orig", "mean_comp", "std_orig", "std_comp"]], use_container_width=True, hide_index=True)


# ============================================================
# 2. XỬ LÝ SONG SONG HADOOP & APACHE SPARK
# ============================================================
elif page == "parallel":
    st.markdown(f'<h1 class="pg-title">{svg("cpu", 19)}Xử lý song song trên Hadoop HDFS & Apache Spark</h1>', unsafe_allow_html=True)

    pb = load_json("parallel_benchmark.json")
    mr_sp = load_json("mr_vs_spark.json")
    plans_path = OUTPUT_DIR / "spark_explain_plans.txt"
    if not pb:
        st.stop()

    pp, cc, jn = pb["partition_pruning"], pb["caching"], pb["join_optimization"]
    sh = pd.DataFrame(pb["shuffle_partitions_tuning"])
    best_sh = sh.loc[sh["elapsed_sec"].idxmin()]
    scaling_rows = pb["strong_scaling"]
    pandas_csv_t = scaling_rows[0]["elapsed_sec"]
    spark_4c_row = next((r for r in scaling_rows if r.get("cores") == 4), None)
    best_spark_t = spark_4c_row["elapsed_sec"] if spark_4c_row else float(best_sh["elapsed_sec"])
    warm_sp = round(pandas_csv_t / max(best_spark_t, 0.001), 1)

    metric_strip([
        ("Spark 4C vs Pandas CSV", f"{warm_sp}x", f"{pandas_csv_t:.2f}s → {best_spark_t:.3f}s (Warm)"),
        ("Partition Pruning", f"{pp['speedup_x']}x", f"{pp['unpartitioned_sec']}s → {pp['partitioned_sec']}s (1/15 thư mục)"),
        ("In-Memory Caching", f"{cc['warm_speedup_x']}x", f"{cc['no_cache_4queries_sec']}s → {cc['cached_warm_4queries_sec']}s"),
        ("BroadcastHashJoin", f"{jn['speedup_x']}x", f"{jn['sort_merge_shuffle_sec']}s → {jn['broadcast_hash_sec']}s"),
    ])

    c1, c2 = st.columns(2)
    with c1:
        short_e = {
            "Pandas (Single-Core Sequential)": "Pandas CSV",
            "Pandas 1 Core (CSV thô)": "Pandas (CSV)",
            "Pandas 1 Core (Parquet+Zstd)": "Pandas (Parquet)",
            "Apache Spark (1 Core)": "Spark 1C",
            "Apache Spark (2 Cores)": "Spark 2C",
            "Apache Spark (4 Cores)": "Spark 4C",
            "Apache Spark (1 Core, Warm)": "Spark 1C (Warm)",
            "Apache Spark (2 Cores, Warm)": "Spark 2C (Warm)",
            "Apache Spark (4 Cores, Warm)": "Spark 4C (Warm)",
        }
        df_sc = pd.DataFrame(scaling_rows)
        df_sc["lbl"] = df_sc["engine"].apply(lambda x: short_e.get(x, x))
        cols_sc = ["#B91C1C" if "Pandas (CSV)" in x or x == "Pandas CSV" else ("#111111" if "4C" in x else "#A3A3A3") for x in df_sc["lbl"]]
        fig_sc = go.Figure(go.Bar(
            x=df_sc["lbl"], y=df_sc["elapsed_sec"], marker_color=cols_sc,
            text=[f"{t:.2f}s ({s}x)" for t, s in zip(df_sc["elapsed_sec"], df_sc["speedup_vs_pandas"])], textposition="outside",
        ))
        fig_sc.update_layout(title="Sliding Window 60s/10s (2.78M dòng): Pandas vs Spark", yaxis_title="Giây")
        fig_sc.update_yaxes(range=[0, df_sc["elapsed_sec"].max() * 1.22])
        st.plotly_chart(clean_chart(fig_sc, height=370, show_legend=False), use_container_width=True)

    with c2:
        fig_sh = go.Figure(go.Scatter(
            x=sh["shuffle_partitions"], y=sh["elapsed_sec"], mode="lines+markers+text",
            line=dict(color="#111111", width=2.2),
            marker=dict(size=9, color=["#C2410C" if x == best_sh["shuffle_partitions"] else "#525252" for x in sh["shuffle_partitions"]]),
            text=[f"{t:.3f}s" for t in sh["elapsed_sec"]], textposition="top center",
        ))
        fig_sh.update_layout(title="Tinh chỉnh spark.sql.shuffle.partitions (4 Cores)", xaxis_title="Shuffle Partitions", yaxis_title="Giây")
        fig_sh.update_yaxes(range=[0, sh["elapsed_sec"].max() * 1.25])
        st.plotly_chart(clean_chart(fig_sh, height=370, show_legend=False), use_container_width=True)

    if mr_sp:
        st.markdown(f'<h3 class="sub-title">{svg("database", 15)}Đối chứng trực tiếp Hadoop MapReduce Streaming vs Apache Spark (4.25M dòng 700 Hz)</h3>', unsafe_allow_html=True)
        df_mr = pd.DataFrame(mr_sp["comparison"])
        mr_cols = ["#B91C1C" if "MapReduce" in e else ("#111111" if "Parquet" in e else "#737373") for e in df_mr["engine"]]
        fig_mr = go.Figure(go.Bar(
            x=df_mr["engine"], y=df_mr["elapsed_sec"], marker_color=mr_cols,
            text=[f"{t:.2f}s ({s}x)" for t, s in zip(df_mr["elapsed_sec"], df_mr["speedup_vs_mr"])], textposition="outside",
        ))
        fig_mr.update_layout(title="GROUP BY label trên 4,255,300 dòng 700 Hz HDFS: MapReduce vs Spark", yaxis_title="Giây")
        fig_mr.update_yaxes(range=[0, df_mr["elapsed_sec"].max() * 1.24])
        st.plotly_chart(clean_chart(fig_mr, height=340, show_legend=False), use_container_width=True)

    opt_df = pd.DataFrame([
        {"Kỹ thuật": "Partition Pruning (S2)", "Trạng thái": "Chưa tối ưu", "Giây": pp["unpartitioned_sec"]},
        {"Kỹ thuật": "Partition Pruning (S2)", "Trạng thái": "Đã tối ưu", "Giây": pp["partitioned_sec"]},
        {"Kỹ thuật": "In-Memory Cache (4 truy vấn)", "Trạng thái": "Chưa tối ưu", "Giây": cc["no_cache_4queries_sec"]},
        {"Kỹ thuật": "In-Memory Cache (4 truy vấn)", "Trạng thái": "Đã tối ưu", "Giây": cc["cached_warm_4queries_sec"]},
        {"Kỹ thuật": "Join Metadata (15 đối tượng)", "Trạng thái": "Chưa tối ưu", "Giây": jn["sort_merge_shuffle_sec"]},
        {"Kỹ thuật": "Join Metadata (15 đối tượng)", "Trạng thái": "Đã tối ưu", "Giây": jn["broadcast_hash_sec"]},
    ])
    fig_opt = px.bar(
        opt_df, x="Kỹ thuật", y="Giây", color="Trạng thái", barmode="group", text="Giây",
        color_discrete_map={"Chưa tối ưu": "#D4D4D4", "Đã tối ưu": "#111111"},
        title="Hiệu năng trước và sau tối ưu Spark",
    )
    fig_opt.update_traces(texttemplate="%{text:.2f}s", textposition="outside")
    fig_opt.update_yaxes(range=[0, opt_df["Giây"].max() * 1.2])
    st.plotly_chart(clean_chart(fig_opt, height=360, show_legend=True), use_container_width=True)

    c_ft, c_pl = st.columns([1, 1.3])
    with c_ft:
        st.markdown(f'<h3 class="sub-title">{svg("shield", 15)}Kiểm thử chịu lỗi HDFS (Replication = 2)</h3>', unsafe_allow_html=True)
        ft_tbl = pd.DataFrame([
            {"Bước": "1", "Thao tác": "Trạng thái ban đầu", "HDFS": "Live datanodes: 2", "Kết quả": "HEALTHY"},
            {"Bước": "2", "Thao tác": "docker stop wesad-datanode2", "HDFS": "Live datanodes: 1", "Kết quả": "Mất 1 node"},
            {"Bước": "3", "Thao tác": "Spark đọc 32Hz + 700Hz", "HDFS": "Đọc từ bản sao datanode1", "Kết quả": "7,035,076 dòng (0% mất)"},
            {"Bước": "4", "Thao tác": "docker start wesad-datanode2", "HDFS": "Live datanodes: 2", "Kết quả": "Tự phục hồi"},
        ])
        st.dataframe(ft_tbl, use_container_width=True, hide_index=True)

    with c_pl:
        st.markdown(f'<h3 class="sub-title">{svg("terminal", 15)}Spark Catalyst Execution Plans</h3>', unsafe_allow_html=True)
        if plans_path.exists():
            raw_p = plans_path.read_text(encoding="utf-8")
            parts = [p.strip() for p in raw_p.split("=" * 78) if p.strip()]
            pmap = {parts[i]: parts[i + 1] for i in range(0, len(parts) - 1, 2)}
            if pmap:
                pick = st.selectbox("Chọn Execution Plan:", list(pmap.keys()), label_visibility="collapsed")
                st.code(pmap[pick], language="text")


# ============================================================
# 3. HẠ TẦNG & TRÌNH DUYỆT HDFS SỐNG
# ============================================================
elif page == "cluster":
    st.markdown(f'<h1 class="pg-title">{svg("server", 19)}Hạ tầng phân tán & Trình duyệt WebHDFS</h1>', unsafe_allow_html=True)

    metric_strip([
        ("HDFS DataNodes", f"{hdfs_st['live_nodes']} / 2", "Replication = 2 · Block = 64 MB"),
        ("Tổng HDFS Blocks", f"{hdfs_st['blocks']}", f"Đã sử dụng {hdfs_st['used_gb']} GB"),
        ("Spark Workers", f"{len(spark_st['workers'])}", f"{spark_st['cores']} Cores · {round(spark_st['memory_mb']/1024, 1)} GB RAM"),
        ("Spark Jobs hoàn tất", f"{len(spark_st['apps'])}", "Lịch sử trực tiếp từ :8080"),
    ])

    col_n, col_f = st.columns([1, 1.35])
    with col_n:
        st.markdown(f'<h3 class="sub-title">{svg("database", 15)}HDFS DataNodes (Live)</h3>', unsafe_allow_html=True)
        if hdfs_st["nodes"]:
            st.dataframe(pd.DataFrame(hdfs_st["nodes"]), use_container_width=True, hide_index=True)

        st.markdown(f'<h3 class="sub-title">{svg("cpu", 15)}Spark Workers (Live)</h3>', unsafe_allow_html=True)
        if spark_st["workers"]:
            wk_df = pd.DataFrame([
                {"Host": w.get("host"), "Cores": w.get("cores"), "RAM (GB)": round(w.get("memory", 0)/1024, 1), "Trạng thái": w.get("state")}
                for w in spark_st["workers"]
            ])
            st.dataframe(wk_df, use_container_width=True, hide_index=True)

    with col_f:
        st.markdown(f'<h3 class="sub-title">{svg("folder", 15)}Trình duyệt tệp & phân bố Block trên HDFS</h3>', unsafe_allow_html=True)
        paths = ["/wesad/bronze/raw_700hz_s2", "/wesad/bronze/multimodal_32hz", "/wesad/silver/bench_700hz", "/wesad/silver/sensor_32hz_opt", "/wesad/gold/window_features"]
        sp = st.selectbox("Đường dẫn HDFS:", paths, index=0)
        rows_h = list_webhdfs(sp)
        if rows_h:
            st.dataframe(pd.DataFrame(rows_h)[["Tên", "Loại", "MB", "Repl", "Block (MB)"]], use_container_width=True, hide_index=True)
            files_h = [r for r in rows_h if r["Loại"] == "FILE" and r["MB"] > 0]
            if files_h:
                pf = st.selectbox("Xem phân bố Block của tệp:", [f["full_path"] for f in files_h])
                blks = list_hdfs_blocks(pf)
                if blks:
                    st.dataframe(pd.DataFrame(blks), use_container_width=True, hide_index=True)

    st.markdown(f'<h3 class="sub-title">{svg("terminal", 15)}Lịch sử Spark Applications (:8080)</h3>', unsafe_allow_html=True)
    if spark_st["apps"]:
        st.dataframe(
            pd.DataFrame([
                {"App ID": a.get("id"), "Tên tác vụ": a.get("name"), "Cores": a.get("cores"), "RAM (MB)": a.get("memoryperslave"), "Thời gian (s)": round(a.get("duration", 0)/1000.0, 2), "Trạng thái": a.get("state")}
                for a in spark_st["apps"][:12]
            ]),
            use_container_width=True, hide_index=True,
        )


# ============================================================
# 4. KIỂM CHỨNG ML & DỮ LIỆU WESAD
# ============================================================
elif page == "validation":
    st.markdown(f'<h1 class="pg-title">{svg("shield", 19)}Kiểm chứng Downstream (Spark MLlib) & Dữ liệu WESAD</h1>', unsafe_allow_html=True)

    ml = load_json("ml_validation.json")
    tl = load_parquet("timeline_1hz.parquet")
    km = load_parquet("kmeans_pca.parquet")

    if ml:
        r0, r1 = ml["downstream_fidelity_comparison"]
        d = ml["fidelity_delta"]
        sp_ml = round(r0["elapsed_sec"] / max(r1["elapsed_sec"], 0.01), 2)

        metric_strip([
            ("Accuracy (Parquet+Zstd)", f"{r1['accuracy']*100:.2f}%", f"CSV gốc: {r0['accuracy']*100:.2f}% (Δ {d['delta_accuracy']})"),
            ("F1-Score (Parquet+Zstd)", f"{r1['f1_score']*100:.2f}%", f"CSV gốc: {r0['f1_score']*100:.2f}% (Δ {d['delta_f1']})"),
            ("Thời gian huấn luyện", f"{r1['elapsed_sec']}s", f"Nhanh hơn {sp_ml}x so với CSV ({r0['elapsed_sec']}s)"),
            ("K-Means Silhouette (k=3)", f"{ml['kmeans_clustering']['silhouette_score']}", "Train 12 người · Test S15–S17"),
        ])

        c1, c2 = st.columns([1.1, 1])
        with c1:
            fi = pd.DataFrame(ml["feature_importance"][:8])
            fig_fi = go.Figure(go.Bar(
                x=fi["importance"][::-1], y=fi["feature"][::-1], orientation="h",
                marker_color="#111111", text=[f"{v*100:.1f}%" for v in fi["importance"][::-1]], textposition="outside",
            ))
            fig_fi.update_layout(title="Top 8 đặc trưng cổ tay quan trọng nhất", xaxis_title="Độ quan trọng")
            fig_fi.update_xaxes(range=[0, fi["importance"].max() * 1.24])
            st.plotly_chart(clean_chart(fig_fi, height=390, show_legend=False), use_container_width=True)

        with c2:
            if km is not None:
                mode_km = st.radio("Tô màu PCA 2D:", ["Trạng thái thật (WESAD)", "Cụm K-Means (k=3)"], horizontal=True, label_visibility="collapsed")
                samp = km.sample(min(len(km), 1800), random_state=42).copy()
                if mode_km.startswith("Trạng"):
                    fig_km = px.scatter(
                        samp, x="pca_x", y="pca_y", color="state_name", hover_data=["subject_id", "cluster"],
                        color_discrete_map={"Baseline": "#737373", "Stress": "#B91C1C", "Amusement": "#D97706", "Meditation": "#15803D"},
                        opacity=0.72, title="Chiếu PCA 2D theo trạng thái sinh lý",
                    )
                else:
                    samp["Cụm"] = samp["cluster"].apply(lambda x: f"Cụm {x}")
                    fig_km = px.scatter(
                        samp, x="pca_x", y="pca_y", color="Cụm", hover_data=["subject_id", "state_name"],
                        color_discrete_map={"Cụm 0": "#111111", "Cụm 1": "#C2410C", "Cụm 2": "#737373"},
                        opacity=0.72, title="Phân cụm Spark MLlib K-Means (k=3)",
                    )
                fig_km.update_traces(marker=dict(size=5))
                st.plotly_chart(clean_chart(fig_km, height=350, show_legend=True), use_container_width=True)

        tbl_rows = list(ml["downstream_fidelity_comparison"])
        if ml.get("live_demo_model_metrics"):
            dm = ml["live_demo_model_metrics"]
            tbl_rows.append({
                "source": dm["model"],
                "train_windows": dm["train_windows"],
                "test_windows": dm["test_windows"],
                "accuracy": dm["accuracy"],
                "f1_score": dm["f1_score"],
                "roc_auc": dm["roc_auc"],
                "elapsed_sec": dm["elapsed_sec"],
            })
        st.dataframe(pd.DataFrame(tbl_rows), use_container_width=True, hide_index=True)

    if tl is not None:
        st.markdown('<h3 class="sub-title">Chuỗi thời gian 1 Hz theo đối tượng</h3>', unsafe_allow_html=True)
        cs, cc2 = st.columns([1, 1.5])
        subjs = sorted(tl["subject_id"].unique(), key=lambda s: int(s[1:]))
        sel_s = cs.selectbox("Đối tượng:", subjs, index=0)
        sel_c = cc2.selectbox("Kênh cảm biến:", ["w_eda", "w_temp", "w_bvp_activity", "w_acc_mag", "c_eda"], index=0)
        sub_tl = tl[tl["subject_id"] == sel_s].sort_values("sec_bucket")
        fig_tl = px.scatter(
            sub_tl, x="sec_bucket", y=sel_c, color="state_name",
            color_discrete_map={"Baseline": "#737373", "Stress": "#B91C1C", "Amusement": "#D97706", "Meditation": "#15803D"},
            title=f"{sel_s} — {sel_c}", labels={"sec_bucket": "Giây", sel_c: sel_c},
        )
        fig_tl.update_traces(marker=dict(size=3.5))
        st.plotly_chart(clean_chart(fig_tl, height=360, show_legend=True), use_container_width=True)


# ============================================================
# 5. GIÁM SÁT & PHÁT LẠI DÒNG CẢM BIẾN STRESS
# ============================================================
elif page == "monitor":
    st.markdown(f'<h1 class="pg-title">{svg("activity", 19)}Giám sát & Phát lại dòng cảm biến Stress</h1>', unsafe_allow_html=True)

    bundle = load_json("live_predictor.json")
    gold_df = load_parquet("gold_features.parquet")
    if not bundle:
        st.stop()

    def predict_prob(mat: np.ndarray) -> np.ndarray:
        xs = (mat - np.array(bundle["mean"])) / np.maximum(np.array(bundle["scale"]), 1e-9)
        z = np.dot(xs, np.array(bundle["coef"])) + bundle["intercept"]
        return (1.0 / (1.0 + np.exp(-np.clip(z, -30, 30)))) * 100.0

    tr, ts = st.tabs(["Phát lại tập Test (S15, S16, S17)", "Mô phỏng thông số thủ công"])

    with tr:
        if gold_df is not None:
            t_subjs = [s for s in ["S15", "S16", "S17"] if s in gold_df["subject_id"].unique()]
            a, b, c = st.columns([1, 2, 1])
            pick_s = a.selectbox("Đối tượng Test:", t_subjs, index=0)
            sg = gold_df[gold_df["subject_id"] == pick_s].sort_values("window_start_sec").reset_index(drop=True)
            sg["prob"] = predict_prob(sg[bundle["features"]].values)
            pos = b.slider("Vị trí dòng thời gian (bước 10s):", 10, len(sg) - 1, min(len(sg) - 1, int(len(sg) * 0.75)))
            thr = c.slider("Ngưỡng cảnh báo (%):", 30, 80, 55, 5)

            cur = sg.iloc[: pos + 1]
            lat = cur.iloc[-1]
            risk = float(lat["prob"])

            metric_strip([
                ("Xác suất Stress", f"{risk:.1f}%", "Vượt ngưỡng cảnh báo" if risk >= thr else "Trong ngưỡng ổn định"),
                ("Nhãn thực tế", str(lat["state_name"]), f"t = {int(lat['window_start_sec'])}s"),
                ("Wrist EDA", f"{lat['w_eda_mean']:.2f} µS", f"Std {lat['w_eda_std']:.3f}"),
                ("Nhiệt độ da", f"{lat['w_temp_mean']:.2f} °C", f"BVP Std {lat['w_bvp_std']:.1f}"),
            ])

            fig_r = go.Figure()
            sp_df = cur[cur["is_stress"] == 1]
            if not sp_df.empty:
                fig_r.add_trace(go.Bar(
                    x=sp_df["window_start_sec"], y=[100] * len(sp_df), width=10,
                    marker_color="rgba(185, 28, 28, 0.12)", name="Nhãn Stress thực tế", hoverinfo="skip",
                ))
            fig_r.add_trace(go.Scatter(x=cur["window_start_sec"], y=cur["prob"], mode="lines", line=dict(color="#111111", width=2.0), name="Xác suất dự đoán (%)"))
            fig_r.add_hline(y=thr, line_dash="dash", line_color="#B91C1C")
            fig_r.update_layout(title=f"Dự đoán Stress theo thời gian — {pick_s}", xaxis_title="Thời gian (giây)", yaxis_title="Xác suất (%)", yaxis_range=[0, 105])
            st.plotly_chart(clean_chart(fig_r, height=390, show_legend=True), use_container_width=True)

    with ts:
        b1, b2, b3 = st.columns(3)
        if b1.button("Mẫu: Nghỉ ngơi", use_container_width=True):
            st.session_state.sv = (0.45, 0.03, 34.6, 32.0, 63.5, 1.2)
        if b2.button("Mẫu: Vận động nhẹ", use_container_width=True):
            st.session_state.sv = (1.80, 0.14, 33.2, 58.0, 64.5, 4.5)
        if b3.button("Mẫu: Căng thẳng", use_container_width=True):
            st.session_state.sv = (6.20, 0.55, 30.8, 95.0, 62.5, 1.8)

        d1, d2, d3, d4, d5, d6 = st.session_state.get("sv", (1.2, 0.08, 33.5, 45.0, 64.0, 2.5))
        ci, co = st.columns([1.15, 1])
        with ci:
            v1 = st.slider("Wrist EDA (µS)", 0.05, 12.0, float(d1), 0.05)
            v2 = st.slider("EDA Std (µS)", 0.0, 2.0, float(d2), 0.01)
            v3 = st.slider("Skin Temp (°C)", 28.0, 37.5, float(d3), 0.1)
            v4 = st.slider("BVP Std", 5.0, 180.0, float(d4), 1.0)
            v5 = st.slider("ACC Mag", 50.0, 80.0, float(d5), 0.5)
            v6 = st.slider("ACC Std", 0.0, 25.0, float(d6), 0.5)

        pr = float(predict_prob(np.array([[v1, v2, v3, v4, v5, v6]]))[0])
        with co:
            bar_c = "#B91C1C" if pr >= 60 else ("#D97706" if pr >= 35 else "#111111")
            fig_g = go.Figure(go.Indicator(
                mode="gauge+number", value=pr,
                number={"suffix": "%", "font": {"size": 42, "color": "#111111"}},
                title={"text": "Xác suất Stress", "font": {"size": 14, "color": "#525252"}},
                gauge={"axis": {"range": [0, 100]}, "bar": {"color": bar_c}, "bgcolor": "#F5F5F5", "borderwidth": 0},
            ))
            fig_g.update_layout(height=300, paper_bgcolor="#FFFFFF", margin=dict(t=40, b=10, l=20, r=20))
            st.plotly_chart(fig_g, use_container_width=True)
            status_txt = "HIGH ALERT — Căng thẳng cao" if pr >= 60 else ("MODERATE — Theo dõi" if pr >= 35 else "NORMAL — Ổn định")
            st.markdown(f"**Trạng thái:** `{status_txt}`")

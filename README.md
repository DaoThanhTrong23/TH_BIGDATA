# Đồ án Thực hành Dữ liệu Lớn (Big Data — GĐ2)
## Hệ thống Nén Bảo toàn Bản chất Dữ liệu và Xử lý Song song Dữ liệu Cảm biến Sức khỏe (WESAD) bằng Apache Hadoop HDFS & Apache Spark

Dự án triển khai hệ thống Big Data hoàn chỉnh theo kiến trúc **Medallion (Bronze → Silver → Gold)** trên bộ dữ liệu thật **WESAD (15 đối tượng S2–S17, 16.43 GB, 7.03 triệu bản ghi)** với 2 trọng tâm cốt lõi:

1. **Kỹ thuật nén không làm mất bản chất dữ liệu trên HDFS:** So sánh `CSV`, `CSV+Gzip`, `Parquet+Snappy`, `Parquet+Zstd`, `ORC+Zlib` và tối ưu Schema (`Int8`/`Float32`). Đạt tỷ lệ nén **6.52x (-84.7%)** trên sóng 700 Hz (`374.23 MB → 57.36 MB`), đọc nhanh hơn **4.55x–8.92x**, giữ **6 partitions song song**, sai số tái tạo **RMSE = 0.0, PRD = 0.0%, Pearson r = 1.0000** (bảo toàn 100% đỉnh R-peak ECG, vượt trội so với giảm tần số thô 4 Hz mất 79.3% đỉnh sóng).
2. **Kỹ thuật xử lý song song bằng Hadoop HDFS & Apache Spark:** Cụm Docker đa node (`1 NameNode + 2 DataNodes`, `replication=2`, `block=64MB`; `1 Spark Master + 2 Spark Workers`, 4 Cores / 4 GB RAM). Thực nghiệm **Pandas vs Spark 4C Warm (nhanh hơn 13.2x)**, **Partition Pruning (3.21x)**, **In-Memory Caching (3.92x)**, **BroadcastHashJoin (1.92x)**, đường cong chữ U **Shuffle Partitions (`16` tối ưu = `0.783s`)**, và **kiểm thử chịu lỗi tắt `datanode2` (0% Data Loss)**.

---

## Thành viên nhóm (HUIT)
| STT | Họ và tên | MSSV | Vai trò chính |
| :---: | :--- | :---: | :--- |
| 1 | **Đào Thanh Trọng** | `2001230991` | Hạ tầng Hadoop/Spark, Kỹ thuật nén bảo toàn & Kiểm thử chịu lỗi HDFS |
| 2 | **Lê Cường Quốc** | `2001230739` | Xử lý song song Apache Spark, Benchmark Scaling & Kiểm chứng MLlib |
| 3 | **Võ Nguyễn Khánh Quỳnh** | `2001230750` | Trực quan hóa Web Dashboard, Tổng hợp Báo cáo Word & Slide Demo |

---

## Cấu trúc thư mục
```text
GD2/
├── docker-compose.yml                   # Cụm 7 containers: HDFS (1+2) + Spark (1+2) + Web Dashboard
├── hadoop.env                           # Cấu hình HDFS (replication=2, blocksize=64MB, WebHDFS)
├── .streamlit/config.toml               # Cấu hình giao diện Web Light Mode
├── docker/
│   ├── spark/Dockerfile                 # apache/spark:3.5.1-python3 + numpy, pandas, pyarrow, scipy, sklearn
│   └── app/Dockerfile                   # Streamlit + Plotly + Requests Web Dashboard
├── src/
│   ├── ingestion/
│   │   └── extract_wesad_to_bronze.py   # Trích xuất WESAD .pkl -> 32Hz (2.78M) + 700Hz S2 (4.25M) + Metadata
│   ├── compression/
│   │   ├── benchmark_compression.py     # Benchmark 5 định dạng nén + Schema Opt trên HDFS
│   │   └── verify_data_fidelity.py      # Kiểm chứng toán học RMSE, PRD%, Pearson r, sóng ECG 700Hz
│   ├── parallel/
│   │   ├── spark_etl_sliding_window.py  # Spark Parallel ETL Silver -> Gold (Sliding Window 60s/10s + explain)
│   │   ├── benchmark_scaling.py         # 5 thực nghiệm xử lý song song (Pandas vs Spark, Pruning, Cache, Join, Shuffle)
│   │   └── check_hdfs_read.py           # Helper xác minh đọc HDFS khi tắt 1 DataNode
│   ├── ml/
│   │   └── spark_ml_validation.py       # Spark MLlib Random Forest (CSV vs Parquet) & K-Means PCA 2D
│   └── app/
│       └── dashboard.py                 # Web Dashboard 5 phân hệ (kết nối WebHDFS & Spark API sống)
├── scripts/
│   ├── test_fault_tolerance.ps1         # Kịch bản kiểm thử chịu lỗi tắt datanode2
│   └── generate_word_report_gd2.py      # Sinh 6 biểu đồ 200 DPI & Báo cáo Word GĐ2
├── output/                              # Kết quả thực nghiệm thực tế (.json, .txt, compact .parquet)
└── docs/
    ├── BaoCao_GD2_BigData_WESAD.docx    # Báo cáo Word GĐ2 đầy đủ
    └── figures/                         # 6 biểu đồ chất lượng cao dùng cho Word & Slide
```

---

## Hướng dẫn chạy nhanh

1. **Dựng cụm Hadoop HDFS + Apache Spark + Web Dashboard:**
```powershell
docker compose up -d --build
```
2. **Truy cập giao diện:**
   - **Web Dashboard:** `http://localhost:8501`
   - **Hadoop HDFS NameNode UI:** `http://localhost:9870`
   - **Apache Spark Master UI:** `http://localhost:8080`
3. **Chạy lại toàn bộ pipeline thực nghiệm** *(cần đặt bộ WESAD giải nén tại `WESAD/S2..S17`)*:
```powershell
# 1. Trích xuất & đẩy lên HDFS Bronze
docker exec wesad-spark-master python3 /opt/workspace/src/ingestion/extract_wesad_to_bronze.py --hz 32
docker exec wesad-namenode hdfs dfs -mkdir -p /wesad/bronze/multimodal_32hz /wesad/bronze/raw_700hz_s2 /wesad/bronze/metadata
docker exec wesad-namenode bash -c "hdfs dfs -put -f /opt/data/bronze/multimodal_32hz/*.csv /wesad/bronze/multimodal_32hz/"
docker exec wesad-namenode bash -c "hdfs dfs -put -f /opt/data/bronze/raw_700hz_s2/*.csv /wesad/bronze/raw_700hz_s2/"
docker exec wesad-namenode hdfs dfs -put -f /opt/data/bronze/metadata/subjects_metadata.csv /wesad/bronze/metadata/

# 2. Thực nghiệm nén bảo toàn & kiểm chứng toán học
docker exec wesad-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 2g --executor-memory 1536m /opt/workspace/src/compression/benchmark_compression.py
docker exec wesad-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 2g --executor-memory 1536m /opt/workspace/src/compression/verify_data_fidelity.py

# 3. Thực nghiệm xử lý song song & chịu lỗi HDFS
docker exec wesad-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 2g --executor-memory 1536m /opt/workspace/src/parallel/spark_etl_sliding_window.py
docker exec wesad-spark-master python3 /opt/workspace/src/parallel/benchmark_scaling.py
.\scripts\test_fault_tolerance.ps1

# 4. Kiểm chứng Downstream ML
docker exec wesad-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 2g --executor-memory 1536m /opt/workspace/src/ml/spark_ml_validation.py
```

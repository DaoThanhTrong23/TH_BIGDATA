# Đồ án Thực hành Dữ liệu Lớn — Giai đoạn 2
## Hệ thống nén bảo toàn bản chất dữ liệu và xử lý song song dữ liệu cảm biến sức khỏe WESAD bằng Apache Hadoop HDFS và Apache Spark

Dự án triển khai hệ thống Big Data hoàn chỉnh theo kiến trúc Medallion ba tầng Bronze, Silver và Gold trên bộ dữ liệu thực tế WESAD gồm 15 đối tượng từ S2 đến S17 với tổng dung lượng 16.43 GB và 7,035,076 bản ghi đã trích xuất, tập trung vào hai trụ cột kỹ thuật cốt lõi:

1. **Kỹ thuật nén không làm mất bản chất dữ liệu trên HDFS:** So sánh CSV, CSV+Gzip, Parquet+Snappy, Parquet+Zstd, ORC+Zlib và tối ưu kiểu dữ liệu Int8/Float32. Trên bộ 700 Hz gồm 4,255,300 dòng, Parquet+Zstd đạt tỷ lệ nén **6.52x**, tiết kiệm **84.67%** dung lượng từ 374.23 MB xuống 57.36 MB, giữ nguyên **6 phân vùng đọc song song**, đọc chỉ **0.817 giây** nhanh hơn CSV+Gzip 8.8 lần và đạt sai số tái tạo **RMSE = 0.0, PRD = 0.0%, Pearson r = 1.0000**.
2. **Kỹ thuật xử lý song song bằng Hadoop và Apache Spark:** Cụm Docker đa nút gồm 1 NameNode, 2 DataNode với `replication = 2`, kích thước khối 64 MB, 1 Spark Master và 2 Spark Worker với 4 nhân CPU và 4 GB RAM.
   - So sánh công bằng Pandas với Apache Spark chạy ấm: `Pandas CSV 8.548 s` -> `Pandas Parquet 2.150 s` -> `Spark 1C 1.954 s` -> `Spark 2C 1.903 s` -> `Spark 4C 1.772 s` và tinh chỉnh `shuffle.partitions = 32` đạt **0.810 s** nhanh hơn Pandas CSV **10.55x** và Pandas Parquet **2.65x**.
   - Đối chứng trực tiếp **Hadoop MapReduce Streaming** và **Apache Spark** trên 4,255,300 dòng 700 Hz: `14.399 s` -> `5.277 s` trên cùng CSV thô **2.73x** -> `2.223 s` trên Parquet+Zstd **6.48x**.
   - Tối ưu Spark: **Partition Pruning 1.58x**, **In-Memory Caching 3.21x**, **BroadcastHashJoin 2.11x** và kiểm thử tắt `wesad-datanode2` đạt **0% mất dữ liệu**.

---

## Thành viên nhóm
| STT | Họ và tên | MSSV | Vai trò chính |
| :---: | :--- | :---: | :--- |
| 1 | **Đào Thanh Trọng** | `2001230991` | Hạ tầng Hadoop và Spark, kỹ thuật nén bảo toàn và kiểm thử chịu lỗi HDFS |
| 2 | **Lê Cường Quốc** | `2001230739` | Xử lý song song Apache Spark, đối chứng MapReduce và kiểm chứng Spark MLlib |
| 3 | **Võ Nguyễn Khánh Quỳnh** | `2001230750` | Trực quan hóa Web Dashboard, tổng hợp báo cáo Word và slide trình bày |

---

## Tài liệu hướng dẫn chi tiết cho thành viên
Xem hướng dẫn cài đặt từng bước, cách chạy nhanh không cần tải 16 GB dữ liệu và quy trình phối hợp Git tại [HUONG_DAN_THANH_VIEN.md](HUONG_DAN_THANH_VIEN.md).

---

## Cấu trúc thư mục
```text
GD2/
├── docker-compose.yml                   # Cụm 7 container: HDFS 1+2, Spark 1+2, Web Dashboard
├── hadoop.env                           # Cấu hình HDFS: replication=2, blocksize=64MB, WebHDFS
├── .streamlit/config.toml               # Cấu hình giao diện Web nền sáng
├── HUONG_DAN_THANH_VIEN.md              # Hướng dẫn cài đặt và làm việc nhóm cho thành viên
├── docker/
│   ├── spark/Dockerfile                 # apache/spark:3.5.1-python3 kèm numpy, pandas, pyarrow, scipy, sklearn
│   └── app/Dockerfile                   # Streamlit, Plotly, Requests
├── src/
│   ├── ingestion/
│   │   └── extract_wesad_to_bronze.py   # Trích xuất đa tiến trình WESAD .pkl -> 32Hz, 700Hz S2 và Metadata
│   ├── compression/
│   │   ├── benchmark_compression.py     # Benchmark 5 định dạng nén trên HDFS với replication=2
│   │   └── verify_data_fidelity.py      # Kiểm chứng toán học RMSE, PRD, Pearson r và sóng ECG 700Hz
│   ├── parallel/
│   │   ├── spark_etl_sliding_window.py  # Spark Parallel ETL Silver -> Gold và xuất Catalyst explain
│   │   ├── benchmark_scaling.py         # 5 thí nghiệm song song: Pandas CSV/Parquet vs Spark 1/2/4C Warm
│   │   ├── mr_vs_spark_compare.py       # Đối chứng Hadoop MapReduce Streaming và Apache Spark trên 700Hz
│   │   ├── mr_mapper.awk                # Mapper AWK chạy trên Hadoop Streaming
│   │   ├── mr_reducer.awk               # Reducer AWK chạy trên Hadoop Streaming
│   │   └── check_hdfs_read.py           # Kiểm tra đọc HDFS khi tắt 1 DataNode
│   ├── ml/
│   │   └── spark_ml_validation.py       # Spark MLlib Random Forest, K-Means PCA 2D và Live Demo LR
│   └── app/
│       └── dashboard.py                 # Web Dashboard 5 phân hệ kết nối sống WebHDFS và Spark API
├── scripts/
│   ├── run_mr_vs_spark.ps1              # Kịch bản chạy đối chứng Hadoop MapReduce và Apache Spark
│   ├── test_fault_tolerance.ps1         # Kịch bản kiểm thử chịu lỗi tắt datanode2
│   └── generate_word_report_gd2.py      # Sinh 7 biểu đồ 200 DPI và báo cáo Word GĐ2
├── output/                              # Kết quả thực nghiệm thực tế: .json, .txt, .parquet gọn
└── docs/
    ├── BaoCao_GD2_BigData_WESAD.docx    # Báo cáo Word GĐ2 hoàn chỉnh
    └── figures/                         # 7 biểu đồ độ phân giải 200 DPI
```

---

## Hướng dẫn chạy nhanh

1. **Dựng cụm Hadoop HDFS, Apache Spark và Web Dashboard:**
```powershell
docker compose up -d --build namenode datanode1 datanode2 spark-master spark-worker-1 spark-worker-2
docker compose up -d --build dashboard
```
2. **Truy cập giao diện:**
   - Web Dashboard: `http://localhost:8501`
   - Hadoop HDFS NameNode UI: `http://localhost:9870`
   - Apache Spark Master UI: `http://localhost:8080`
3. **Chạy lại toàn bộ pipeline thực nghiệm** khi đã đặt bộ WESAD giải nén tại `WESAD/S2..S17`:
```powershell
# 1. Trích xuất và đẩy lên HDFS Bronze
docker exec wesad-spark-master python3 /opt/workspace/src/ingestion/extract_wesad_to_bronze.py --hz 32 --workers 4
docker exec wesad-namenode hdfs dfs -mkdir -p /wesad/bronze/multimodal_32hz /wesad/bronze/raw_700hz_s2 /wesad/bronze/metadata
docker exec wesad-namenode bash -c "hdfs dfs -put -f /opt/data/bronze/multimodal_32hz/*.csv /wesad/bronze/multimodal_32hz/"
docker exec wesad-namenode bash -c "hdfs dfs -put -f /opt/data/bronze/raw_700hz_s2/*.csv /wesad/bronze/raw_700hz_s2/"
docker exec wesad-namenode hdfs dfs -put -f /opt/data/bronze/metadata/subjects_metadata.csv /wesad/bronze/metadata/

# 2. Thực nghiệm nén bảo toàn và kiểm chứng toán học
docker exec wesad-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 1g --executor-memory 1g /opt/workspace/src/compression/benchmark_compression.py
docker exec wesad-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 1g --executor-memory 1g /opt/workspace/src/compression/verify_data_fidelity.py

# 3. Thực nghiệm xử lý song song, MapReduce vs Spark và chịu lỗi HDFS
docker exec wesad-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 1g --executor-memory 1g /opt/workspace/src/parallel/spark_etl_sliding_window.py
docker exec wesad-spark-master python3 /opt/workspace/src/parallel/benchmark_scaling.py
.\scripts\run_mr_vs_spark.ps1
.\scripts\test_fault_tolerance.ps1

# 4. Kiểm chứng Spark MLlib thống nhất
docker exec wesad-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 1g --executor-memory 1g /opt/workspace/src/ml/spark_ml_validation.py
```

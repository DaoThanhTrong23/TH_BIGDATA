# Hướng dẫn cài đặt, chạy dự án và phối hợp nhóm

Tài liệu này dành cho các thành viên trong nhóm khi tải mã nguồn đồ án Thực hành Dữ liệu lớn Giai đoạn 2 từ GitHub về máy cá nhân để chạy thử, kiểm tra giao diện web, chạy lại thực nghiệm trên Hadoop và Apache Spark hoặc đóng góp mã nguồn qua Git.

- **Kho mã nguồn:** https://github.com/DaoThanhTrong23/TH_BIGDATA
- **Thành viên nhóm:**
  - Đào Thanh Trọng — MSSV: `2001230991`
  - Lê Cường Quốc — MSSV: `2001230739`
  - Võ Nguyễn Khánh Quỳnh — MSSV: `2001230750`

---

## 1. Yêu cầu trước khi bắt đầu

Trước khi tải mã nguồn, máy tính cần cài sẵn:

1. **Git:** Dùng để tải mã nguồn và đẩy nhánh làm việc lên GitHub.
2. **Docker Desktop:** Đang mở và ở trạng thái `Engine running`.
   - Khuyến nghị cấp tối thiểu **6 GB đến 8 GB RAM** cho Docker.
   - Ổ đĩa `C:` cần còn trống tối thiểu **10 GB đến 15 GB** để lưu các Docker image của Hadoop, Spark và Dashboard.
3. **PowerShell** trên Windows để chạy các lệnh bên dưới.

---

## 2. Tải mã nguồn về máy

Mở PowerShell tại thư mục muốn lưu dự án và chạy:

```powershell
git clone https://github.com/DaoThanhTrong23/TH_BIGDATA.git
cd TH_BIGDATA
```

---

## 3. Hai cách chạy dự án

Tùy vào mục đích làm việc, bạn chọn **Cách 1** nếu chỉ muốn xem giao diện web, số liệu và báo cáo, hoặc chọn **Cách 2** nếu muốn tự chạy lại toàn bộ thực nghiệm từ dữ liệu gốc.

### Cách 1: Chạy nhanh giao diện Web và cụm Docker trong khoảng 3 đến 5 phút

Kho mã nguồn đã lưu sẵn toàn bộ tệp kết quả thực nghiệm gọn trong thư mục `output/`, vì vậy **không cần tải bộ dữ liệu WESAD 16.43 GB** vẫn mở được đầy đủ 5 phân hệ trên web.

**Bước 1 — Dựng cụm Hadoop HDFS và Apache Spark trước** để tránh nghẽn đĩa khi build song song:

```powershell
docker compose up -d --build namenode datanode1 datanode2 spark-master spark-worker-1 spark-worker-2
```

**Bước 2 — Dựng tiếp container giao diện Web** sau khi bước 1 chạy xong:

```powershell
docker compose up -d --build dashboard
```

**Bước 3 — Kiểm tra tất cả 7 container đã ở trạng thái `Up`:**

```powershell
docker compose ps
```

**Bước 4 — Mở trình duyệt kiểm tra 3 địa chỉ sau:**
- Giao diện Web phân tích và trình diễn: `http://localhost:8501`
- Giao diện quản trị Hadoop HDFS NameNode: `http://localhost:9870`
- Giao diện quản trị Apache Spark Master: `http://localhost:8080`

> Lưu ý: Nếu máy cấu hình yếu và chỉ cần xem nhanh giao diện Web mà không cần mở cụm Hadoop và Spark, bạn chỉ cần chạy một lệnh duy nhất là `docker compose up -d --build dashboard` rồi mở `http://localhost:8501`.

---

### Cách 2: Tự chạy lại toàn bộ thực nghiệm từ dữ liệu WESAD gốc

Chỉ thực hiện cách này nếu bạn muốn tự trích xuất 7.03 triệu dòng dữ liệu, nạp lên HDFS và chạy lại các bài đo nén, xử lý song song và học máy trên máy cá nhân.

#### Bước 2.1: Đặt bộ dữ liệu WESAD vào đúng vị trí
Tải bộ dữ liệu WESAD gốc từ `https://uni-siegen.sciebo.de/s/pYjSgfOVs6Ntahr/download` hoặc chép trực tiếp từ máy nhóm trưởng, sau đó giải nén vào thư mục `WESAD/` nằm ngay trong thư mục gốc dự án sao cho cấu trúc đúng như sau:

```text
TH_BIGDATA/
└── WESAD/
    ├── S2/
    │   ├── S2.pkl
    │   └── S2_readme.txt
    ├── S3/
    ...
    └── S17/
```

#### Bước 2.2: Khởi động cụm Docker và kiểm tra 2 DataNode đã kết nối

```powershell
docker compose up -d --build namenode datanode1 datanode2 spark-master spark-worker-1 spark-worker-2
docker compose up -d --build dashboard
docker exec wesad-namenode hdfs dfsadmin -report | Select-String "Live datanodes"
```

Kết quả phải hiện `Live datanodes (2)`.

#### Bước 2.3: Trích xuất dữ liệu và nạp lên Hadoop HDFS tầng Bronze

```powershell
# Trích xuất đa tiến trình 15 đối tượng 32 Hz, tệp nguyên bản 700 Hz của S2 và bảng metadata
docker exec wesad-spark-master python3 /opt/workspace/src/ingestion/extract_wesad_to_bronze.py --hz 32 --workers 4

# Tạo thư mục và đẩy dữ liệu lên HDFS
docker exec wesad-namenode hdfs dfs -mkdir -p /wesad/bronze/multimodal_32hz /wesad/bronze/raw_700hz_s2 /wesad/bronze/metadata
docker exec wesad-namenode bash -c "hdfs dfs -put -f /opt/data/bronze/multimodal_32hz/*.csv /wesad/bronze/multimodal_32hz/"
docker exec wesad-namenode bash -c "hdfs dfs -put -f /opt/data/bronze/raw_700hz_s2/*.csv /wesad/bronze/raw_700hz_s2/"
docker exec wesad-namenode hdfs dfs -put -f /opt/data/bronze/metadata/subjects_metadata.csv /wesad/bronze/metadata/

# Kiểm tra dung lượng và phân bố 6 khối 64 MB trên 2 DataNode
docker exec wesad-namenode hdfs dfs -du -h /wesad/bronze
docker exec wesad-namenode hdfs fsck /wesad/bronze/raw_700hz_s2 -files -blocks -locations
```

#### Bước 2.4: Chạy thực nghiệm nén bảo toàn bản chất dữ liệu

```powershell
# Đo 5 định dạng nén trên bộ 32 Hz và bộ 700 Hz với replication = 2
docker exec wesad-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --driver-memory 1g --executor-memory 1g `
  /opt/workspace/src/compression/benchmark_compression.py

# Kiểm chứng sai số RMSE, PRD, Pearson r và sóng ECG 700 Hz
docker exec wesad-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --driver-memory 1g --executor-memory 1g `
  /opt/workspace/src/compression/verify_data_fidelity.py
```

#### Bước 2.5: Chạy thực nghiệm xử lý song song, MapReduce vs Spark và kiểm thử chịu lỗi HDFS

```powershell
# Spark Parallel ETL tạo tầng Gold cửa sổ trượt 60 giây và xuất Catalyst Plan
docker exec wesad-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --driver-memory 1g --executor-memory 1g `
  /opt/workspace/src/parallel/spark_etl_sliding_window.py

# Chạy 5 thí nghiệm xử lý song song: Pandas CSV/Parquet vs Spark 1/2/4C Warm, Pruning, Caching, Broadcast Join, Shuffle
docker exec wesad-spark-master python3 /opt/workspace/src/parallel/benchmark_scaling.py

# Chạy đối chứng trực tiếp Hadoop MapReduce Streaming và Apache Spark trên 4,255,300 dòng 700 Hz
.\scripts\run_mr_vs_spark.ps1

# Chạy kịch bản tắt wesad-datanode2 để kiểm thử chịu lỗi replication = 2
.\scripts\test_fault_tolerance.ps1
```

#### Bước 2.6: Chạy kiểm chứng mô hình Spark MLlib thống nhất

```powershell
docker exec wesad-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --driver-memory 1g --executor-memory 1g `
  /opt/workspace/src/ml/spark_ml_validation.py

docker restart wesad-dashboard
```

---

## 4. Cấu trúc dự án và chức năng từng tệp

| Đường dẫn | Chức năng chính |
| :--- | :--- |
| `docker-compose.yml` | Định nghĩa 7 container gồm 1 NameNode, 2 DataNode, 1 Spark Master, 2 Spark Worker và 1 Web Dashboard. |
| `hadoop.env` | Cấu hình HDFS với kích thước khối 64 MB, hệ số sao lưu `dfs.replication=2` và bật WebHDFS. |
| `docker/spark/Dockerfile` | Môi trường Apache Spark 3.5.1 kèm Python, NumPy, Pandas, PyArrow, SciPy và Scikit-learn. |
| `docker/app/Dockerfile` | Môi trường Streamlit và Plotly chạy giao diện web ở cổng 8501. |
| `src/ingestion/extract_wesad_to_bronze.py` | Đọc tệp `.pkl` của 15 đối tượng, xuất tập 32 Hz, tập 700 Hz nguyên bản của S2 và tệp metadata. |
| `src/compression/benchmark_compression.py` | So sánh 5 định dạng nén trên HDFS gồm CSV, CSV+Gzip, Parquet+Snappy, Parquet+Zstd và ORC+Zlib. |
| `src/compression/verify_data_fidelity.py` | Kiểm chứng sai số tái tạo bằng RMSE, PRD, Pearson r, KS-test và đối chứng sóng ECG 700 Hz. |
| `src/parallel/spark_etl_sliding_window.py` | Chạy ETL song song Silver sang Gold, ghép metadata bằng Broadcast Join và xuất kế hoạch Catalyst. |
| `src/parallel/benchmark_scaling.py` | Đo hiệu năng Pandas CSV/Parquet so với Spark 1/2/4C Warm, Partition Pruning, Caching, Broadcast Join và Shuffle Tuning. |
| `src/parallel/mr_vs_spark_compare.py` | Đối chứng trực tiếp Hadoop MapReduce Streaming và Apache Spark trên 4,255,300 dòng 700 Hz. |
| `src/ml/spark_ml_validation.py` | Huấn luyện Random Forest đối chứng CSV gốc với Parquet đã nén, K-Means PCA 2D và mô hình Live Demo Spark MLlib. |
| `src/app/dashboard.py` | Giao diện web 5 phân hệ đọc dữ liệu từ `output/` và truy vấn trực tiếp API của NameNode, Spark Master. |
| `scripts/run_mr_vs_spark.ps1` | Kịch bản chạy Hadoop Streaming MapReduce kèm Spark đối chứng trên bộ 700 Hz. |
| `scripts/test_fault_tolerance.ps1` | Kịch bản tự động tắt một DataNode, chạy Spark đọc 7.03 triệu dòng và khởi động lại DataNode. |
| `scripts/generate_word_report_gd2.py` | Tự động vẽ 7 biểu đồ độ phân giải 200 DPI và xuất tệp báo cáo Word từ số liệu trong `output/`. |
| `docs/BaoCao_GD2_BigData_WESAD.docx` | Báo cáo Word hoàn chỉnh giai đoạn 2. |

---

## 5. Quy trình làm việc nhóm trên GitHub

Để ghi nhận đầy đủ đóng góp của cả 3 thành viên trên mục **Insights -> Contributors** của GitHub, mỗi thành viên làm việc theo quy trình sau và **không push trực tiếp lên `main`**:

1. **Cập nhật nhánh `main` mới nhất trước khi làm:**
   ```powershell
   git checkout main
   git pull origin main
   ```
2. **Tạo nhánh riêng theo nhiệm vụ của mình:**
   - Quốc: `git checkout -b feat/spark-parallel-quoc`
   - Quỳnh: `git checkout -b feat/dashboard-docs-quynh`
   - Trọng: `git checkout -b feat/hdfs-compression-trong`
3. **Sau khi chỉnh sửa xong, kiểm tra tệp thay đổi và commit:**
   ```powershell
   git status
   git add .
   git commit -m "mo ta ngan gon thay doi da lam"
   git push -u origin <ten-nhanh-cua-ban>
   ```
4. **Mở Pull Request trên GitHub** từ nhánh của bạn vào `main` để nhóm trưởng kiểm tra và gộp nhánh.

> Lưu ý quan trọng: Tuyệt đối **không xóa `.gitignore`** và **không đẩy thư mục `WESAD/` hoặc `data/`** lên GitHub vì dung lượng hàng chục GB sẽ làm lỗi kho chứa.

---

## 6. Tắt cụm và xử lý nhanh các lỗi thường gặp

### Tắt cụm Docker khi không sử dụng
```powershell
docker compose down
```
> Lưu ý: Dữ liệu đã lưu trên HDFS nằm trong Docker Volumes nên lần sau bật lại bằng `docker compose up -d` vẫn còn nguyên.

### Một số lỗi hay gặp và cách xử lý

| Tình huống lỗi | Nguyên nhân | Cách khắc phục |
| :--- | :--- | :--- |
| `write .../metadata_v2.db: input/output error` khi build Docker | Ổ `C:` đầy hoặc cache build bị treo khi build song song | Dọn trống ổ `C:` tối thiểu 10 GB, restart Docker Desktop, chạy `docker builder prune -f` rồi build tách riêng cụm Hadoop/Spark trước, `dashboard` sau. |
| `put: .../multimodal_32hz/*.csv: No such file or directory` | PowerShell truyền nguyên ký tự `*` vào container không qua bash | Luôn bọc lệnh `hdfs dfs -put` có dấu `*` trong `bash -c "..."` như mục 2.3. |
| Sửa `src/app/dashboard.py` nhưng F5 trình duyệt chưa đổi | Container chưa tải lại tệp mới qua mount Windows | Chạy `docker restart wesad-dashboard`, chờ 3 giây rồi bấm `Ctrl + F5`. |
| Không mở được `http://localhost:8501` hoặc `9870` | Container chưa lên hẳn hoặc cổng đang bị chương trình khác chiếm | Chạy `docker compose ps` kiểm tra trạng thái, hoặc xem log bằng `docker logs wesad-dashboard`. |
| Lỗi `PermissionError` khi chạy `generate_word_report_gd2.py` | Tệp Word cũ đang mở trong Microsoft Word | Đóng cửa sổ Microsoft Word rồi chạy lại lệnh `python scripts/generate_word_report_gd2.py`. |

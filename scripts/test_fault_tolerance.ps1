# Step 4C - Hadoop HDFS Fault Tolerance Demo Script (Replication = 2)
# Chung minh khi 1 DataNode bi sap (datanode2), Spark van doc & xu ly du lieu tren HDFS binh thuong!

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "  KIEM THU CHIU LOI HADOOP HDFS (REPLICATION = 2)" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

Write-Host "`n[1/4] Trang thai HDFS truoc khi tat datanode2:" -ForegroundColor Yellow
docker exec wesad-namenode hdfs dfsadmin -report | Select-String "Live datanodes"

Write-Host "`n[2/4] Mo phong su co: Tat dot ngot wesad-datanode2..." -ForegroundColor Red
docker stop wesad-datanode2 | Out-Null
Start-Sleep -Seconds 5

Write-Host "`n[3/4] Chay truy van Apache Spark doc du lieu 700Hz (4.25M dong) & 32Hz (2.78M dong) tu HDFS khi mat 1 DataNode:" -ForegroundColor Green
docker exec wesad-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --driver-memory 1g --executor-memory 1536m `
  /opt/workspace/src/parallel/check_hdfs_read.py

Write-Host "`n[4/4] Khoi phuc lai wesad-datanode2 va kiem tra HDFS tu phuc hoi:" -ForegroundColor Yellow
docker start wesad-datanode2 | Out-Null
Start-Sleep -Seconds 15
docker exec wesad-namenode hdfs dfsadmin -report | Select-String "Live datanodes"
Write-Host "`n[DONE] Hoan tat kich ban kiem thu chiu loi HDFS!" -ForegroundColor Green

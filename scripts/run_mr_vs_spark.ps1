# Step 4D - Doi chung truc tiep Hadoop MapReduce Streaming vs Apache Spark tren 4.25M dong 700Hz HDFS

Write-Host "==================================================================" -ForegroundColor Cyan
Write-Host "  BENCHMARK: HADOOP MAPREDUCE STREAMING vs APACHE SPARK (700 Hz)" -ForegroundColor Cyan
Write-Host "==================================================================" -ForegroundColor Cyan

# Copy awk mapper/reducer into namenode container
docker cp .\src\parallel\mr_mapper.awk wesad-namenode:/tmp/mr_mapper.awk
docker cp .\src\parallel\mr_reducer.awk wesad-namenode:/tmp/mr_reducer.awk

Write-Host "`n[1/2] Dang chay Hadoop MapReduce Streaming tren /wesad/bronze/raw_700hz_s2 (4,255,300 dong)..." -ForegroundColor Yellow
docker exec wesad-namenode hdfs dfs -rm -r -f /wesad/mr_output/label_stats_700hz | Out-Null

$sw = [System.Diagnostics.Stopwatch]::StartNew()
docker exec wesad-namenode hadoop jar /opt/hadoop-3.2.1/share/hadoop/tools/lib/hadoop-streaming-3.2.1.jar `
  -D mapreduce.framework.name=local `
  -D mapreduce.job.reduces=1 `
  -files /tmp/mr_mapper.awk,/tmp/mr_reducer.awk `
  -input /wesad/bronze/raw_700hz_s2 `
  -output /wesad/mr_output/label_stats_700hz `
  -mapper "awk -f mr_mapper.awk" `
  -reducer "awk -f mr_reducer.awk"
$mrExit = $LASTEXITCODE
$sw.Stop()
if ($mrExit -ne 0) { throw "Hadoop MapReduce Streaming failed with exit code $mrExit" }
$mrSec = [math]::Round($sw.Elapsed.TotalSeconds, 3)

Write-Host "`n[MR RESULT] Hadoop MapReduce hoan thanh trong $mrSec giay:" -ForegroundColor Green
docker exec wesad-namenode hdfs dfs -cat /wesad/mr_output/label_stats_700hz/part-*

Write-Host "`n[2/2] Dang chay Apache Spark 4 Cores cho cung bai toan & luu output/mr_vs_spark.json..." -ForegroundColor Yellow
docker exec wesad-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --driver-memory 1g --executor-memory 1g `
  /opt/workspace/src/parallel/mr_vs_spark_compare.py --mr-sec $mrSec

# Chạy toàn bộ pipeline trên hạ tầng thật: HDFS -> Kafka -> producer -> Spark Streaming -> analytics -> đối soát.
#   powershell -ExecutionPolicy Bypass -File scripts\run_full_stack.ps1                 # phát lại nhanh toàn bộ file
#   powershell -ExecutionPolicy Bypass -File scripts\run_full_stack.ps1 -SkipProduce    # topic đã có dữ liệu
# Lưu ý: Spark dùng checkpoint /credit_card_analytics/_checkpoints/spark_stream — chạy lại chỉ xử lý offset mới.
param([switch]$SkipProduce, [double]$MinInterval = 0, [double]$MaxInterval = 0)
. "$PSScriptRoot\env.ps1"
$ErrorActionPreference = 'Continue'
New-Item -ItemType Directory -Force logs, deliverables\evidence | Out-Null

& "$PSScriptRoot\start_hdfs.ps1"
& "$PSScriptRoot\start_kafka.ps1"

if (-not $SkipProduce) {
  python -m src.ingestion.producer --sink kafka --min-interval $MinInterval --max-interval $MaxInterval `
    --stats-out deliverables/evidence/kafka_producer_full.json
}
docker exec cc-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic credit-card-transactions

$env:JAVA_HOME = $env:SPARK_JAVA_HOME
python -m src.processing.spark_streaming --available-now --metrics-out deliverables/evidence/spark_stream_batches.jsonl *> logs\spark_full_run.log
Select-String -Path logs\spark_full_run.log -Pattern 'Tổng kết' -Encoding utf8 | ForEach-Object Line

python -m src.analytics.aggregate --storage hdfs --publish
Copy-Item data\exports\export_manifest.json deliverables\evidence\hdfs_export_manifest.json -Force
python -m src.analytics.spark_aggregate *> logs\spark_analytics.log
Select-String -Path logs\spark_analytics.log -Pattern 'Spark analytics' -Encoding utf8 | ForEach-Object Line
python scripts/reconcile_exports.py

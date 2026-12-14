# Demo thời gian thực: Spark Streaming chạy trước, chờ query sẵn sàng, sau đó producer phát N giao dịch
# với khoảng nghỉ ngẫu nhiên 1–5 giây vào một topic riêng; Spark ghi ra <hdfs_root>/realtime_demo.
param(
  [int]$Records = 25,
  [int]$TriggerSec = 5,
  [string]$Topic = 'credit-card-transactions-rt',
  [string]$OutputRoot = 'hdfs://localhost:9000/credit_card_analytics/realtime_demo'
)
. "$PSScriptRoot\env.ps1"
New-Item -ItemType Directory -Force logs | Out-Null
docker exec cc-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists `
  --topic $Topic --partitions 1 --replication-factor 1

$stamp = Get-Date -Format 'yyyyMMdd_HHmmss'
$sparkLog = "logs\spark_realtime_$stamp.log"
$metrics = "deliverables/evidence/spark_realtime_batches.jsonl"
Remove-Item $metrics -ErrorAction SilentlyContinue
$timeout = 60 + 4 * $Records + 60
$env:JAVA_HOME = $env:SPARK_JAVA_HOME
$spark = Start-Process python -ArgumentList @('-m', 'src.processing.spark_streaming', '--topic', $Topic,
  '--output-root', $OutputRoot, '--checkpoint', "$OutputRoot/_checkpoints/rt_$stamp", '--starting-offsets', 'latest',
  '--trigger-sec', $TriggerSec, '--timeout-sec', $timeout, '--metrics-out', $metrics) `
  -RedirectStandardOutput $sparkLog -RedirectStandardError "$sparkLog.err" -PassThru -WindowStyle Hidden

Write-Host "Chờ Spark query khởi động (log: $sparkLog)..."
for ($i = 0; $i -lt 120; $i++) {
  if ((Test-Path $sparkLog) -and (Select-String -Path $sparkLog -Pattern 'Query' -Quiet)) { break }
  Start-Sleep 2
}
Start-Sleep 10   # để micro-batch đầu (rỗng) chạy xong và offset 'latest' được chốt
Write-Host "Spark sẵn sàng sau ~$($i*2+10)s. Bắt đầu phát $Records giao dịch (1–5 giây/giao dịch)..."
python -m src.ingestion.producer --sink kafka --topic $Topic --min-interval 1 --max-interval 5 `
  --max-records $Records --seed 7 --stats-out deliverables/evidence/kafka_producer_realtime.json
Write-Host "Producer xong; chờ Spark kết thúc (timeout $timeout s)..."
$spark.WaitForExit()
Get-Content $metrics
Select-String -Path $sparkLog -Pattern 'Tổng kết'

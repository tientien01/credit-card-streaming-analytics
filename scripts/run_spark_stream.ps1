# Chạy Spark Structured Streaming (Kafka -> HDFS). Tham số được chuyển thẳng cho module Python, ví dụ:
#   .\scripts\run_spark_stream.ps1 --available-now
#   .\scripts\run_spark_stream.ps1 --timeout-sec 180 --starting-offsets latest
. "$PSScriptRoot\env.ps1"
$env:JAVA_HOME = $env:SPARK_JAVA_HOME
python -m src.processing.spark_streaming @args

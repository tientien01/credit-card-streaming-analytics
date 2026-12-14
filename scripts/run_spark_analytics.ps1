# PySpark analytics trên HDFS: processed/valid -> exports_spark/ (+ bản sao data/exports/spark/)
. "$PSScriptRoot\env.ps1"
$env:JAVA_HOME = $env:SPARK_JAVA_HOME
python -m src.analytics.spark_aggregate @args

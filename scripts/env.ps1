# Thiết lập biến môi trường cho phiên PowerShell hiện tại. Dùng: . .\scripts\env.ps1
# Chỉnh các đường dẫn dưới đây theo máy của từng thành viên (đã kiểm chứng trên máy dev Windows 11).
$ErrorActionPreference = 'Stop'
$ProjectRoot = Split-Path -Parent $PSScriptRoot
if (-not $env:SPARK_JAVA_HOME) { $env:SPARK_JAVA_HOME = 'C:\Program Files\Eclipse Adoptium\jdk-17.0.20.101-hotspot' }  # Java 17+ cho PySpark 4.x
if (-not $env:HADOOP_JAVA_HOME) { $env:HADOOP_JAVA_HOME = 'C:\Java\jdk8' }   # Hadoop 3.2.4 chạy với JDK 8
if (-not $env:HADOOP_HOME) { $env:HADOOP_HOME = 'C:\Hadoop' }
$env:PYTHONIOENCODING = 'utf-8'
$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"
Set-Location $ProjectRoot
Write-Host "ProjectRoot=$ProjectRoot  SPARK_JAVA_HOME=$env:SPARK_JAVA_HOME  HADOOP_HOME=$env:HADOOP_HOME"

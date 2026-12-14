# Thiết lập biến môi trường cho phiên PowerShell hiện tại. Dùng: . .\scripts\env.ps1
# Tự dò đường dẫn theo cách cài phổ biến của lab; muốn chỉ định thì đặt biến trước khi chạy:
#   HADOOP_HOME, HADOOP_JAVA_HOME (JDK 8), SPARK_JAVA_HOME, KAFKA_HOME, KAFKA_JAVA_HOME (JDK 17 cho Kafka 4.x)
# Kiểm tra toàn bộ môi trường: powershell -ExecutionPolicy Bypass -File scripts\check_env.ps1
$ErrorActionPreference = 'Stop'
$ProjectRoot = Split-Path -Parent $PSScriptRoot

function Find-FirstDir([string[]]$Patterns, [string]$MustContain = '') {
  foreach ($p in $Patterns) {
    $hits = Get-Item -Path $p -ErrorAction SilentlyContinue | Where-Object { $_.PSIsContainer } |
      Sort-Object FullName -Descending
    foreach ($h in $hits) {
      if (-not $MustContain -or (Test-Path (Join-Path $h.FullName $MustContain))) { return $h.FullName }
    }
  }
  return $null
}

# Python: ưu tiên venv của dự án (.venv) nếu chưa kích hoạt venv nào
$venvPy = Join-Path $ProjectRoot '.venv\Scripts\python.exe'
if (-not $env:VIRTUAL_ENV -and (Test-Path $venvPy)) { $env:PATH = "$(Split-Path $venvPy);$env:PATH" }

if (-not $env:HADOOP_HOME) {
  $env:HADOOP_HOME = Find-FirstDir @('C:\Hadoop', 'C:\hadoop\hadoop-*', 'C:\hadoop-*') 'bin\hdfs.cmd'
}
if (-not $env:HADOOP_JAVA_HOME) {   # Hadoop 3.2.x chạy với JDK 8
  $env:HADOOP_JAVA_HOME = Find-FirstDir @('C:\Java\jdk8', 'C:\Java\jdk-1.8*', 'C:\Java\jdk1.8*',
    'C:\Program Files\Eclipse Adoptium\jdk-8*', 'C:\Program Files\Java\jdk1.8*', 'C:\Program Files\Java\jdk-8*') 'bin\java.exe'
  if (-not $env:HADOOP_JAVA_HOME) { $env:HADOOP_JAVA_HOME = $env:JAVA_HOME }
}
if (-not $env:SPARK_JAVA_HOME) { $env:SPARK_JAVA_HOME = $env:JAVA_HOME }   # Spark 3.5.9: JDK 8/11/17
if (-not $env:KAFKA_HOME) {
  $env:KAFKA_HOME = Find-FirstDir @('C:\Kafka\kafka_*', 'C:\kafka\kafka_*', 'C:\Kafka', 'C:\kafka_*') 'bin\windows\kafka-server-start.bat'
}

$env:PYTHONIOENCODING = 'utf-8'
$py = Get-Command python -ErrorAction SilentlyContinue
if ($py) { $env:PYSPARK_PYTHON = $py.Source; $env:PYSPARK_DRIVER_PYTHON = $py.Source }
# Dự án dùng PySpark cài bằng pip (có sẵn jar). SPARK_HOME trỏ bản Spark khác phiên bản sẽ làm job lỗi.
Remove-Item Env:\SPARK_HOME -ErrorAction SilentlyContinue
if ($env:HADOOP_HOME) { $env:PATH = "$env:HADOOP_HOME\bin;$env:PATH" }
Set-Location $ProjectRoot
Write-Host "ProjectRoot=$ProjectRoot"
Write-Host "python=$($py.Source)  HADOOP_HOME=$env:HADOOP_HOME  KAFKA_HOME=$env:KAFKA_HOME"
Write-Host "HADOOP_JAVA_HOME=$env:HADOOP_JAVA_HOME  SPARK_JAVA_HOME=$env:SPARK_JAVA_HOME"

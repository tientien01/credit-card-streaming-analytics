# Kiểm tra môi trường trước khi chạy dự án. Dùng:
#   powershell -ExecutionPolicy Bypass -File scripts\check_env.ps1
# Mỗi mục in [ĐẠT] / [CẢNH BÁO] / [THIẾU] kèm cách khắc phục. Thoát với mã 1 nếu có mục [THIẾU].
[Console]::OutputEncoding = [Text.Encoding]::UTF8
. "$PSScriptRoot\env.ps1" | Out-Null
$ErrorActionPreference = 'Continue'
$script:fail = 0
function Ok($m) { Write-Host "[ĐẠT]     $m" -ForegroundColor Green }
function Warn($m, $fix) { Write-Host "[CẢNH BÁO] $m" -ForegroundColor Yellow; if ($fix) { Write-Host "           -> $fix" } }
function Bad($m, $fix) { Write-Host "[THIẾU]   $m" -ForegroundColor Red; if ($fix) { Write-Host "           -> $fix" }; $script:fail++ }
function Test-Port($p) { $c = New-Object Net.Sockets.TcpClient; try { $c.ConnectAsync('127.0.0.1', $p).Wait(800) -and $c.Connected } catch { $false } finally { $c.Dispose() } }
function Get-JavaMajor($home_) {
  $java = Join-Path $home_ 'bin\java.exe'
  if (-not (Test-Path $java)) { return $null }
  $v = (& $java -version 2>&1 | Select-Object -First 1).ToString()
  if ($v -match '"1\.(\d+)') { return [int]$Matches[1] } elseif ($v -match '"(\d+)') { return [int]$Matches[1] } else { return $null }
}

Write-Host "== Python"
$py = Get-Command python -ErrorAction SilentlyContinue
if (-not $py) { Bad 'Không có python trong PATH' 'Cài Python 3.10/3.11, tạo venv: python -m venv .venv' } else {
  $ver = (& python -c "import sys;print('%d.%d' % sys.version_info[:2])").Trim()
  if ($py.Source -notlike "*\.venv\*" -and -not $env:VIRTUAL_ENV) { Warn "Đang dùng Python ngoài venv: $($py.Source)" 'python -m venv .venv; .\.venv\Scripts\python -m pip install -r requirements.txt' }
  if ($ver -in '3.10', '3.11') { Ok "Python $ver ($($py.Source))" } else { Warn "Python ${ver}: PySpark 3.5.9 hỗ trợ chính thức 3.8–3.11" 'Nên tạo .venv bằng Python 3.10 hoặc 3.11' }
  $mods = & python -c "import importlib.util as u;print(','.join(m for m in ['pandas','yaml','requests','kafka','pyspark','pytest'] if u.find_spec(m) is None))"
  if ($mods) { Bad "Thiếu thư viện Python: $mods" 'python -m pip install -r requirements.txt' } else {
    $psv = (& python -c "import pyspark;print(pyspark.__version__)").Trim()
    if ($psv -eq '3.5.9') { Ok "Thư viện đủ, PySpark $psv" } else { Bad "PySpark $psv, dự án cần 3.5.9" 'python -m pip install -r requirements.txt' }
  }
}

Write-Host "== Java"
$sj = Get-JavaMajor $env:SPARK_JAVA_HOME
if ($sj -in 8, 11, 17) { Ok "Java $sj cho Spark ($env:SPARK_JAVA_HOME)" } else { Bad "Không có JDK 8/11/17 cho Spark (SPARK_JAVA_HOME/JAVA_HOME=$env:SPARK_JAVA_HOME)" 'Cài JDK 17 và đặt JAVA_HOME' }

Write-Host "== Hadoop (HDFS)"
if (-not $env:HADOOP_HOME) { Bad 'Không tìm thấy Hadoop' 'Cài Hadoop 3.2.x theo lab, đặt $env:HADOOP_HOME' } else {
  Ok "HADOOP_HOME=$env:HADOOP_HOME"
  foreach ($f in 'bin\winutils.exe', 'bin\hadoop.dll') { if (-not (Test-Path (Join-Path $env:HADOOP_HOME $f))) { Bad "Thiếu $f trong HADOOP_HOME" 'Chép winutils.exe/hadoop.dll đúng phiên bản Hadoop vào bin' } }
  $hj = Get-JavaMajor $env:HADOOP_JAVA_HOME
  if ($hj -eq 8) { Ok "JDK 8 cho Hadoop ($env:HADOOP_JAVA_HOME)" } else { Warn "Không thấy JDK 8 cho Hadoop (HADOOP_JAVA_HOME=$env:HADOOP_JAVA_HOME)" 'Hadoop 3.2.x cần JDK 8 (hoặc đặt JAVA_HOME trong etc\hadoop\hadoop-env.cmd)' }
}
if ((Test-Port 9000) -and (Test-Port 9870)) { Ok 'HDFS đang chạy (9000, 9870)' } else { Warn 'HDFS chưa chạy' 'powershell -ExecutionPolicy Bypass -File scripts\start_hdfs.ps1' }

Write-Host "== Kafka"
if (-not $env:KAFKA_HOME) { Bad 'Không tìm thấy Kafka' 'Giải nén Kafka (vd. C:\Kafka\kafka_2.13-4.x) hoặc đặt $env:KAFKA_HOME' } else {
  $jar = Get-ChildItem (Join-Path $env:KAFKA_HOME 'libs') -Filter 'kafka_2.1*-*.jar' -ErrorAction SilentlyContinue | Where-Object { $_.Name -notmatch 'test|sources|javadoc' } | Select-Object -First 1
  $kv = if ($jar -and $jar.Name -match 'kafka_[\d.]+-([\d.]+)\.jar') { $Matches[1] } else { '?' }
  Ok "KAFKA_HOME=$env:KAFKA_HOME (Kafka $kv)"
  $kjHome = if ($env:KAFKA_JAVA_HOME) { $env:KAFKA_JAVA_HOME } else { $env:JAVA_HOME }
  $kj = Get-JavaMajor $kjHome
  if ($kv -like '4.*' -and $kj -lt 17) { Bad "Kafka $kv cần JDK 17+, đang có Java $kj ($kjHome)" 'Đặt $env:KAFKA_JAVA_HOME tới JDK 17' } elseif ($kj) { Ok "Java $kj cho Kafka" }
}
if (Test-Port 9092) { Ok 'Kafka đang chạy (9092)' } else { Warn 'Kafka chưa chạy' 'powershell -ExecutionPolicy Bypass -File scripts\start_kafka_local.ps1' }

Write-Host "== Dữ liệu"
$csv = Join-Path $ProjectRoot 'data\raw\User0_credit_card_transactions.csv'
if (Test-Path $csv) { Ok "Dataset: $csv ($((Get-Item $csv).Length) byte)" } else { Warn 'Chưa có dataset đầy đủ (vẫn chạy thử được với data/samples/sample_20.csv)' 'Tải theo data/DATASET_SOURCE.md, lưu vào data\raw\' }

Write-Host "== Airflow (WSL)"
if (-not (Get-Command wsl.exe -ErrorAction SilentlyContinue)) { Bad 'Chưa cài WSL' 'wsl --install -d Ubuntu-22.04, rồi cài Airflow theo lab' } else {
  $af = (wsl.exe -e bash -lc 'test -x "${AIRFLOW_VENV:-$HOME/airflow_env}/bin/airflow" && echo yes || echo no' 2>$null | Out-String).Trim()
  if ($af -eq 'yes') { Ok 'Airflow có trong WSL (~/airflow_env)' } else { Bad 'Không thấy Airflow trong WSL (~/airflow_env)' 'Cài Airflow theo lab (venv ~/airflow_env) hoặc export AIRFLOW_VENV trong ~/.bashrc' }
  $cfg = Join-Path $env:USERPROFILE '.wslconfig'
  if ((Test-Path $cfg) -and (Select-String -Path $cfg -Pattern '^\s*networkingMode\s*=\s*mirrored' -Quiet)) { Ok 'WSL dùng mạng mirrored (WSL gọi HDFS qua 127.0.0.1)' } else { Warn 'WSL không ở chế độ mirrored' 'Không bắt buộc: env.sh tự dùng IP gateway. Nếu WSL không gọi được HDFS, thêm networkingMode=mirrored vào %USERPROFILE%\.wslconfig rồi wsl --shutdown' }
}
if (Test-Port 8080) { Ok 'Airflow UI đang chạy (8080)' } else { Warn 'Airflow chưa chạy' 'Trong WSL: bash scripts/airflow_wsl/start_airflow.sh' }

Write-Host ''
if ($script:fail) { Write-Host "Có $script:fail mục [THIẾU] cần xử lý trước khi chạy." -ForegroundColor Red; exit 1 }
Write-Host 'Môi trường đủ để chạy. Mục [CẢNH BÁO] về dịch vụ chưa chạy là bình thường trước khi khởi động.' -ForegroundColor Green

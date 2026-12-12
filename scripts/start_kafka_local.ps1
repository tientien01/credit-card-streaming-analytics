# Khởi động Kafka cài sẵn trên máy (không dùng Docker), KRaft single node, rồi tạo topic.
# Thay thế cho scripts\start_kafka.ps1 (bản Docker). Dùng:
#   powershell -ExecutionPolicy Bypass -File scripts\start_kafka_local.ps1
# Biến môi trường tùy chọn:
#   KAFKA_HOME       thư mục cài Kafka (mặc định C:\Kafka\kafka_2.13-4.3.1)
#   KAFKA_JAVA_HOME  JDK 17+ cho Kafka 4.x (mặc định lấy JAVA_HOME hiện tại)
# Dừng Kafka: đóng cửa sổ Kafka, hoặc chạy  & "$env:KAFKA_HOME\bin\windows\kafka-server-stop.bat"
param([string]$Topic = 'credit-card-transactions', [int]$Partitions = 1)
. "$PSScriptRoot\env.ps1"
$ErrorActionPreference = 'Continue'

if (-not $env:KAFKA_HOME) { $env:KAFKA_HOME = 'C:\Kafka\kafka_2.13-4.3.1' }
if ($env:KAFKA_JAVA_HOME) { $env:JAVA_HOME = $env:KAFKA_JAVA_HOME }
$bin = Join-Path $env:KAFKA_HOME 'bin\windows'
$conf = Join-Path $env:KAFKA_HOME 'config\server.properties'
if (-not (Test-Path "$bin\kafka-server-start.bat")) { throw "Không tìm thấy Kafka tại KAFKA_HOME=$env:KAFKA_HOME" }
Write-Host "KAFKA_HOME=$env:KAFKA_HOME  JAVA_HOME=$env:JAVA_HOME"

# Kiểm tra cổng 9092 trực tiếp: kafka-topics.bat trả exit code 0 cả khi không có broker
function Test-KafkaUp {
  $c = New-Object Net.Sockets.TcpClient
  try { return $c.ConnectAsync('127.0.0.1', 9092).Wait(1000) -and $c.Connected } catch { return $false } finally { $c.Dispose() }
}

if (Test-KafkaUp) {
  Write-Host 'Kafka đã chạy sẵn ở localhost:9092.'
} else {
  # Format storage KRaft lần đầu (bỏ qua nếu log.dirs đã có meta.properties)
  $logDir = (Select-String -Path $conf -Pattern '^log.dirs=(.+)$').Matches[0].Groups[1].Value
  if (-not (Test-Path (Join-Path $logDir 'meta.properties'))) {
    $clusterId = (& "$bin\kafka-storage.bat" random-uuid | Select-Object -Last 1).Trim()
    & "$bin\kafka-storage.bat" format --standalone -t $clusterId -c $conf
  }
  # Đường dẫn log4j mặc định của bản .bat dùng "\" nên log4j không đọc được -> chỉ định rõ bằng "/"
  $log4j = (Join-Path $env:KAFKA_HOME 'config\log4j2.yaml') -replace '\\', '/'
  $env:KAFKA_LOG4J_OPTS = "-Dlog4j2.configurationFile=file:///$log4j"
  # Mở broker trong cửa sổ riêng để xem log; đóng cửa sổ = dừng Kafka
  # Đường dẫn tương đối (cwd = KAFKA_HOME): tránh lỗi cmd /k bỏ dấu ngoặc kép khi có nhiều cặp "..."
  # --override log.retention.ms=-1: tắt xóa segment quá hạn. Trên Windows, Kafka không xóa/đổi tên được file
  # segment đang mở (KAFKA-1194) -> đánh dấu log dir hỏng và tự tắt broker ~20s sau khi khởi động.
  # Không sửa server.properties; chỉ áp dụng cho phiên chạy này.
  Start-Process cmd.exe -ArgumentList '/k', 'title Kafka broker && bin\windows\kafka-server-start.bat config\server.properties --override log.retention.ms=-1' -WorkingDirectory $env:KAFKA_HOME
  for ($i = 0; $i -lt 60 -and -not (Test-KafkaUp); $i++) { Start-Sleep 2 }
  if (-not (Test-KafkaUp)) { throw 'Kafka không khởi động được sau 120s, xem log trong cửa sổ Kafka.' }
}

# Các lệnh tool dùng cấu hình log gọn (chỉ in cảnh báo/lỗi)
$toolsLog4j = (Join-Path $env:KAFKA_HOME 'config\tools-log4j2.yaml') -replace '\\', '/'
$env:KAFKA_LOG4J_OPTS = "-Dlog4j2.configurationFile=file:///$toolsLog4j"
& "$bin\kafka-topics.bat" --bootstrap-server localhost:9092 --create --if-not-exists `
  --topic $Topic --partitions $Partitions --replication-factor 1
& "$bin\kafka-topics.bat" --bootstrap-server localhost:9092 --describe --topic $Topic

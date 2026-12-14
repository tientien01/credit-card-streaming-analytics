# Khởi động Kafka cài sẵn trên máy (không dùng Docker), KRaft single node, rồi tạo topic.
# Thay thế cho scripts\start_kafka.ps1 (bản Docker). Dùng:
#   powershell -ExecutionPolicy Bypass -File scripts\start_kafka_local.ps1
# Biến môi trường tùy chọn:
#   KAFKA_HOME       thư mục cài Kafka (mặc định: env.ps1 tự dò C:\Kafka\kafka_*, C:\kafka\kafka_*, C:\kafka_*)
#   KAFKA_JAVA_HOME  JDK cho Kafka: 4.x cần JDK 17+, 3.x chạy được JDK 8/11/17 (mặc định lấy JAVA_HOME)
# Hỗ trợ cả Kafka 4.x (config\server.properties) và 3.x KRaft (config\kraft\server.properties).
# Dừng Kafka: đóng cửa sổ Kafka, hoặc chạy  & "$env:KAFKA_HOME\bin\windows\kafka-server-stop.bat"
param([string]$Topic = 'credit-card-transactions', [int]$Partitions = 1)
. "$PSScriptRoot\env.ps1"
$ErrorActionPreference = 'Continue'

if (-not $env:KAFKA_HOME) { throw 'Không tìm thấy Kafka. Đặt $env:KAFKA_HOME = thư mục cài Kafka (có bin\windows) rồi chạy lại.' }
if ($env:KAFKA_JAVA_HOME) { $env:JAVA_HOME = $env:KAFKA_JAVA_HOME }
$bin = Join-Path $env:KAFKA_HOME 'bin\windows'
if (-not (Test-Path "$bin\kafka-server-start.bat")) { throw "Không tìm thấy Kafka tại KAFKA_HOME=$env:KAFKA_HOME" }
# Kafka 3.x để cấu hình KRaft ở config\kraft\, Kafka 4.x để ở config\
$confRel = if (Test-Path (Join-Path $env:KAFKA_HOME 'config\kraft\server.properties')) { 'config\kraft\server.properties' } else { 'config\server.properties' }
$conf = Join-Path $env:KAFKA_HOME $confRel
Write-Host "KAFKA_HOME=$env:KAFKA_HOME  config=$confRel  JAVA_HOME=$env:JAVA_HOME"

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
    # Cấu hình 3.x đã khai báo controller.quorum.voters; cấu hình 4.x cần --standalone
    if (Select-String -Path $conf -Pattern '^controller.quorum.voters=' -Quiet) {
      & "$bin\kafka-storage.bat" format -t $clusterId -c $conf
    } else {
      & "$bin\kafka-storage.bat" format --standalone -t $clusterId -c $conf
    }
  }
  # Đường dẫn log4j mặc định của bản .bat dùng "\" nên log4j không đọc được -> chỉ định rõ bằng "/"
  # (Kafka 4.x dùng log4j2.yaml; Kafka 3.x dùng log4j.properties và không bị lỗi này)
  $log4j = (Join-Path $env:KAFKA_HOME 'config\log4j2.yaml') -replace '\\', '/'
  if (Test-Path $log4j) { $env:KAFKA_LOG4J_OPTS = "-Dlog4j2.configurationFile=file:///$log4j" }
  # Mở broker trong cửa sổ riêng để xem log; đóng cửa sổ = dừng Kafka
  # Đường dẫn tương đối (cwd = KAFKA_HOME): tránh lỗi cmd /k bỏ dấu ngoặc kép khi có nhiều cặp "..."
  # --override log.retention.ms=-1: tắt xóa segment quá hạn. Trên Windows, Kafka không xóa/đổi tên được file
  # segment đang mở (KAFKA-1194) -> đánh dấu log dir hỏng và tự tắt broker ~20s sau khi khởi động.
  # --override log.cleaner.enable=false: cùng lỗi đó với bộ nén log (compaction) của __consumer_offsets,
  # xảy ra khi topic này đã tích đủ dữ liệu (broker tắt sau vài phút, log ghi "all log dirs ... have failed").
  # Không sửa server.properties; chỉ áp dụng cho phiên chạy này.
  Start-Process cmd.exe -ArgumentList '/k', "title Kafka broker && bin\windows\kafka-server-start.bat $confRel --override log.retention.ms=-1 --override log.cleaner.enable=false" -WorkingDirectory $env:KAFKA_HOME
  for ($i = 0; $i -lt 60 -and -not (Test-KafkaUp); $i++) { Start-Sleep 2 }
  if (-not (Test-KafkaUp)) { throw 'Kafka không khởi động được sau 120s, xem log trong cửa sổ Kafka.' }
}

# Các lệnh tool dùng cấu hình log gọn (chỉ in cảnh báo/lỗi)
# Tên file khác nhau theo bản Kafka 4.x: tools-log4j2.yaml hoặc tool-log4j2.yaml
$toolsLog4j = (@('config\tools-log4j2.yaml', 'config\tool-log4j2.yaml') | ForEach-Object { Join-Path $env:KAFKA_HOME $_ } |
  Where-Object { Test-Path $_ } | Select-Object -First 1)
if ($toolsLog4j) { $toolsLog4j = $toolsLog4j -replace '\\', '/' }
if ($toolsLog4j) { $env:KAFKA_LOG4J_OPTS = "-Dlog4j2.configurationFile=file:///$toolsLog4j" } else { Remove-Item Env:\KAFKA_LOG4J_OPTS -ErrorAction SilentlyContinue }
& "$bin\kafka-topics.bat" --bootstrap-server localhost:9092 --create --if-not-exists `
  --topic $Topic --partitions $Partitions --replication-factor 1
& "$bin\kafka-topics.bat" --bootstrap-server localhost:9092 --describe --topic $Topic

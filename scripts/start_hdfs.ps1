# Khởi động NameNode + DataNode của Hadoop cài sẵn (KHÔNG format). Log ghi vào logs/hdfs_*.log
. "$PSScriptRoot\env.ps1"
$ErrorActionPreference = 'Continue'   # lệnh hdfs.cmd ghi log ra stderr, không coi là lỗi
if (-not $env:HADOOP_HOME) { throw 'Không tìm thấy Hadoop. Đặt $env:HADOOP_HOME rồi chạy lại.' }
$env:JAVA_HOME = $env:HADOOP_JAVA_HOME
New-Item -ItemType Directory -Force logs | Out-Null
function Test-Port($p) { [bool](Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue) }
if (Test-Port 9000) { Write-Host 'NameNode đã chạy (9000)' } else {
  Start-Process "$env:HADOOP_HOME\bin\hdfs.cmd" -ArgumentList 'namenode' -WindowStyle Hidden `
    -RedirectStandardOutput logs\hdfs_namenode.out.log -RedirectStandardError logs\hdfs_namenode.log
  Start-Sleep 20
}
if (Test-Port 9866) { Write-Host 'DataNode đã chạy (9866)' } else {
  Start-Process "$env:HADOOP_HOME\bin\hdfs.cmd" -ArgumentList 'datanode' -WindowStyle Hidden `
    -RedirectStandardOutput logs\hdfs_datanode.out.log -RedirectStandardError logs\hdfs_datanode.log
  Start-Sleep 20
}
# NameNode mới bật nằm ở safe mode (chỉ đọc) vài chục giây; chờ thoát hẳn rồi mới tạo thư mục.
& "$env:HADOOP_HOME\bin\hdfs.cmd" dfsadmin -safemode wait
python -m src.storage.hdfs_setup

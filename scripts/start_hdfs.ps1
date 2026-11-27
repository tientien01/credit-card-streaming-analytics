# Khởi động NameNode + DataNode của Hadoop cài sẵn (KHÔNG format). Log ghi vào logs/hdfs_*.log
. "$PSScriptRoot\env.ps1"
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
& "$env:HADOOP_HOME\bin\hdfs.cmd" dfsadmin -safemode get
python -m src.storage.hdfs_setup

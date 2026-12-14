# Khởi động Kafka (Docker, KRaft single node) và tạo topic theo configs/pipeline.yaml.
param([string]$Topic = 'credit-card-transactions', [int]$Partitions = 1)
. "$PSScriptRoot\env.ps1"
docker compose up -d kafka
for ($i = 0; $i -lt 30; $i++) {
  docker exec cc-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list *> $null
  if ($LASTEXITCODE -eq 0) { break }; Start-Sleep 2
}
docker exec cc-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists `
  --topic $Topic --partitions $Partitions --replication-factor 1
docker exec cc-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $Topic

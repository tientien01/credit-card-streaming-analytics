# Thiết lập môi trường

Ưu tiên tận dụng môi trường đã cài trong các bài thực hành. Docker Compose chỉ bổ sung nếu nhóm quyết định sử dụng Docker.

## Phiên bản cần thống nhất

| Thành phần | Phiên bản đã xác nhận |
|---|---|
| OS / WSL | TBD |
| Java | TBD |
| Python | TBD |
| Kafka | TBD |
| Spark / PySpark và Kafka connector | TBD |
| Hadoop | TBD |
| Airflow | TBD |
| Power BI | TBD |

## Cấu hình local

PowerShell:

```powershell
Copy-Item .env.example .env
```

Bash / WSL:

```bash
cp .env.example .env
```

Tải CSV vào `data/raw/`, chỉnh địa chỉ Kafka và HDFS theo môi trường đã chọn. Không commit `.env`.

Chưa có scripts khởi động hay dependency lock; mỗi thành viên bổ sung hướng dẫn chạy đã kiểm chứng sau khi hoàn thành phần phụ trách.

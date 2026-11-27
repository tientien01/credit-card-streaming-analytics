Báo cáo và slide được viết cho nhóm đồ án và giảng viên chấm HD10.

Pipeline đã chạy thật end-to-end trên máy này: CSV → Kafka → Spark Streaming → HDFS → thống kê → CSV cho Power BI, cộng Airflow DAG. Riêng Power BI chưa làm được vì máy không có Power BI Desktop. Báo cáo Word 17 trang và 5 slide đã tạo xong. Tôi chưa commit gì.

## Dataset
- File `User0_credit_card_transactions.csv` tải từ link trong README, lưu ở `data/raw/` (đã gitignore). File gồm 19.963 giao dịch.
- Đây là **dữ liệu tổng hợp** do IBM sinh bằng mô phỏng, không phải giao dịch thật. Tôi đối chiếu qua Kaggle API: đúng file trong bộ `ealtman2019/credit-card-transactions`, trùng kích thước 1.899.258 byte. Giấy phép Apache 2.0.
- Nguồn và mã SHA-256 ghi trong [data/DATASET_SOURCE.md](data/DATASET_SOURCE.md).

## Kết quả lần chạy cuối (27/11/2026)
| Bước | Kết quả |
|---|---|
| Producer → Kafka | 19.963 message, 0 lỗi gửi (phát lại nhanh toàn bộ file) |
| Demo nhịp 1–5 giây | 25 giao dịch, khoảng nghỉ đo được 1,16–4,92 giây; Spark xử lý trong 10 micro-batch |
| Spark Streaming | 19.963 vào → 19.936 hợp lệ, 27 fraud bị loại, 0 lỗi dữ liệu, 0 trùng |
| Tổng giao dịch thành công | 1.620.374,41 USD = 41.826.107.227 VND (tỷ giá API 25.812,62) |
| Đối soát | Bản pandas, bản PySpark và CSV gốc khớp 100% theo merchant, ngày, tháng, năm |
| Test tiêm lỗi (Kafka + Spark + HDFS) | Dữ liệu kiểm thử riêng: 28 vào → 20 hợp lệ, 7 bị loại đúng lý do, 1 trùng bị bỏ |
| Airflow | `airflow dags test` trong Docker: 4/4 task thành công |
| Chế độ local (không cần hạ tầng) | Kết quả giống hệt đường Kafka/Spark |
| Kiểm thử tự động | 43/43 đạt, có cả test chạy với Kafka/HDFS thật |

Khi chạy thật tôi gặp và sửa 7 lỗi, ghi đủ trong mục 8 của báo cáo. Đáng kể nhất: Spark 4 làm hỏng cả micro-batch khi gặp một dòng lỗi; WebHDFS chậm ~21 giây mỗi lần đọc; driver Spark treo khi tải jar Kafka. Kết quả chạy HDFS lần đầu (trước khi sửa) được di chuyển, không xóa, sang `/credit_card_analytics/_archive/`. Dữ liệu HDFS có sẵn của bạn không bị đụng tới.

## Chưa kiểm chứng
- Dashboard Power BI và việc tự refresh trên Power BI Service.
- Airflow scheduler chạy tự động nhiều ngày liên tiếp (mới chạy thử cho một ngày).
- Nhánh dự phòng tỷ giá (Web Scraping, tỷ giá tĩnh): khi chạy API không lỗi nên nhánh này chỉ được kiểm bằng unit test.
- Toàn bộ file ở nhịp 1–5 giây (cần khoảng 16–17 giờ), và chạy trên cluster nhiều node.

## Cần nhóm xác nhận
- Giao dịch có `Errors?` (vd. Insufficient Balance) hiện vẫn được tính là thành công, vì đề chỉ loại fraud.
- Dữ liệu 2002–2020 đang được quy đổi theo tỷ giá hiện tại.
- Data contract chưa được các thành viên duyệt.
- Tên thành viên đang để trống trong báo cáo và slide.
- Checklist đầy đủ ở mục 10 của báo cáo.

## Kiểm tra trình bày
Tôi render báo cáo và slide bằng chính Microsoft Word và PowerPoint trên máy, rồi xem lại từng trang. Đã sửa: mục lục tự liệt kê chính nó, sơ đồ kiến trúc quá nhỏ, tiêu đề slide 3 bị tràn, chữ tràn khung ở slide 2.

Kafka (container Docker), HDFS và Docker Desktop vẫn đang chạy. Dừng Kafka bằng `docker compose down`.

Lệnh chạy chi tiết ở [docs/setup.md](docs/setup.md); chạy lại toàn bộ bằng `scripts\run_full_stack.ps1`, chạy không cần hạ tầng bằng `python scripts/run_local_pipeline.py`.

## Files
- [Bao_cao_Credit_Card_Streaming_Analytics.docx](deliverables/report/Bao_cao_Credit_Card_Streaming_Analytics.docx)
- [Slide_Credit_Card_Streaming_Analytics.pptx](deliverables/slides/Slide_Credit_Card_Streaming_Analytics.pptx)
- [contracts/DATA_CONTRACT.md](contracts/DATA_CONTRACT.md)
- Mã nguồn: [src/](src/), DAG: [airflow/dags/](airflow/dags/), script tích hợp: [scripts/](scripts/), kiểm thử: [tests/](tests/)
- Minh chứng (log, số liệu từng lần chạy): [deliverables/evidence/](deliverables/evidence/)
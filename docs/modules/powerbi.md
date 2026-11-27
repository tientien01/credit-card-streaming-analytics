# Power BI (TV4) — hướng dẫn kết nối

> **Trạng thái: chưa kiểm chứng.** Môi trường chạy prototype không có Power BI Desktop, nên chưa có file `.pbix`
> và chưa có ảnh dashboard. Phần dưới đây là hướng dẫn để TV4 thực hiện và tự xác nhận.

## Nguồn dữ liệu

| Cách | Đường dẫn | Ghi chú |
|---|---|---|
| Thư mục local (đơn giản nhất) | `data/exports/*.csv` | Get Data → Text/CSV, File Origin = 65001 UTF-8 |
| HDFS qua Power BI | `http://<host>:9870` → `/credit_card_analytics/exports/` | Get Data → *Hadoop File (HDFS)*; cần kiểm tra trên máy TV4 |
| HDFS qua WebHDFS URL | `http://127.0.0.1:9870/webhdfs/v1/credit_card_analytics/exports/agg_by_day.csv?op=OPEN&user.name=<user>` | Get Data → Web |

## Bảng đề xuất

- Fact: `transactions_valid.csv` (19.936 dòng trong lần chạy 27/11/2026).
- Bảng tổng hợp sẵn: `agg_by_merchant`, `agg_by_day`, `agg_by_month`, `agg_by_year`, `agg_merchant_by_month`.
- KPI: `kpi_summary.csv` (tổng giao dịch, tổng VND/USD, số fraud bị loại, tỷ giá + nguồn).

Kiểu dữ liệu: `txn_date_iso` → Date; `total_amount_vnd`, `amount_vnd` → Whole number; `total_amount_usd` → Decimal.

## Visual tối thiểu theo đề bài

1. Tổng giá trị & số lượng giao dịch theo **merchant** (bar, Top N).
2. Theo **ngày** (line theo `txn_date_iso`).
3. Theo **tháng** (`year_month`) và **năm** (`year`).
4. Thẻ KPI: tổng giao dịch thành công, tổng VND, số fraud đã loại.

## Refresh

Airflow (`credit_card_daily_analytics`) cập nhật CSV mỗi ngày và ghi `exports/_LAST_REFRESH.json`. Việc refresh dataset trên Power BI Service (on-premises gateway hoặc REST API `refreshes`) **chưa được triển khai** — nhóm cần chọn cơ chế.

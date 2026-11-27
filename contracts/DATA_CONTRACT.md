# Data contract — Credit Card Streaming Analytics (v1.0.0)

Trạng thái: **đề xuất, đã cài đặt và kiểm thử trong prototype**; nhóm cần rà soát và xác nhận (xem mục 6).
Hằng số trong mã: [src/common/schema.py](../src/common/schema.py).

## 1. CSV nguồn → Producer

| Cột CSV | Kiểu gốc | Ghi chú |
|---|---|---|
| User, Card | số nguyên | `User` luôn = 0 trong file User0 |
| Year, Month, Day, Time | số / `HH:MM` | Không có giây; processing thêm `:00` |
| Amount | chuỗi `$123.45` | Có thể âm (`$-473.00`) = hoàn tiền/đảo giao dịch |
| Use Chip | chuỗi | Swipe / Chip / Online Transaction |
| Merchant Name | số (chuỗi) | Mã merchant đã ẩn danh hóa, không phải tên thật |
| Merchant City, Merchant State, Zip | chuỗi | `ONLINE` → State và Zip rỗng; State có thể là tên quốc gia |
| MCC | số | Merchant Category Code |
| Errors? | chuỗi | Rỗng nếu không lỗi |
| Is Fraud? | `Yes`/`No` | |

Header thiếu bất kỳ cột nào ở trên → producer dừng ngay (`SourceSchemaError`).

## 2. Kafka → Spark (topic `credit-card-transactions`)

- Key: `txn_id` (UTF-8). Value: JSON UTF-8 theo [kafka_message.schema.json](kafka_message.schema.json).
- Producer giữ nguyên giá trị dạng chuỗi, không lọc hay biến đổi (tách biệt trách nhiệm TV1/TV2).
- `txn_id = U<user>-C<card>-R<source_row:06d>` — xác định (deterministic) nên phát lại cùng file sẽ cho cùng khóa → khử trùng được.
- Khoảng nghỉ giữa hai message: `uniform(min_interval, max_interval)` giây, mặc định 1–5 (configs/pipeline.yaml).
- Đảm bảo giao nhận: at-least-once (producer `acks=all`, Spark checkpoint). Trùng lặp xử lý ở mục 4.

## 3. Spark/Processor → HDFS

Gốc: `hdfs://localhost:9000/credit_card_analytics` (local: `data/lake/run_<id>`). Định dạng CSV UTF-8 có header, mỗi micro-batch ≥1 file `part-*.csv`.

| Đường dẫn | Nội dung |
|---|---|
| `processed/valid/` | Giao dịch hợp lệ, `is_fraud=false` — nguồn duy nhất cho thống kê giao dịch thành công |
| `processed/fraud/` | Giao dịch `Is Fraud? = Yes` — lưu riêng cho phân tích fraud, **không** tính vào giao dịch thành công |
| `processed/rejected/` | Bản ghi lỗi dữ liệu + `reject_reason` + `raw_json` |
| `exports/` | CSV tổng hợp cho Power BI (do analytics/Airflow ghi) |
| `exports_spark/` | Bảng tổng hợp do PySpark analytics ghi (dùng đối soát) |
| `_checkpoints/spark_stream/` | Checkpoint Structured Streaming |

### Schema `processed/valid` và `processed/fraud`

| Cột | Kiểu | Quy tắc |
|---|---|---|
| txn_id | string | Từ message |
| source_row | long | Từ message |
| user_id, card_id | int | Ép kiểu từ `user`, `card` |
| card_key | string | `<user_id>-<card_id>` (thông tin thẻ) |
| txn_date | string | **dd/mm/yyyy** (yêu cầu đề bài) |
| txn_time | string | **hh:mm:ss** (yêu cầu đề bài) |
| txn_date_iso | string | yyyy-mm-dd (để Power BI nhận kiểu Date) |
| txn_timestamp | string | yyyy-mm-dd hh:mm:ss (giờ địa phương của dataset, không gắn múi giờ) |
| year, month, day, hour | int | |
| weekday | string | Mon…Sun |
| merchant_name, merchant_city, merchant_state, zip, mcc, use_chip | string | Trim; zip bỏ `.0`, đệm 5 chữ số |
| errors | string | Rỗng nếu không lỗi |
| has_error | bool | `errors` khác rỗng |
| is_refund | bool | `amount_usd < 0` |
| is_fraud | bool | `Yes/Y/True/1` → true; `No/N/False/0` → false |
| amount_usd | double | Bỏ `$`, giữ dấu, làm tròn 2 chữ số |
| fx_rate | double | Tỷ giá USD→VND áp dụng cho micro-batch |
| fx_source | string | `api` \| `scrape` \| `static_fallback` \| `manual` |
| fx_rate_at | string | Thời điểm lấy tỷ giá (UTC) |
| amount_vnd | long | `round(amount_usd × fx_rate)` |
| processed_at | string | Thời điểm xử lý micro-batch (UTC) |

Boolean ghi dạng `true`/`false` ở cả Spark và bản Python.

### Quy tắc loại bản ghi lỗi (`processed/rejected`)

Kiểm tra theo thứ tự, lý do đầu tiên gặp được ghi vào `reject_reason`:
`malformed_json` → `column_count_mismatch` → `missing_fields:<ds>` (txn_id, user, card, year, month, day, time, amount, merchant_name, is_fraud) → `invalid_user|card|year|month|day` → `invalid_time` → `invalid_datetime` (ngày/giờ không tồn tại) → `invalid_amount` → `invalid_fraud_flag`.

Schema: `txn_id, source_row, reject_reason, raw_json, processed_at`.

## 4. Analytics → Power BI (`data/exports/`, `hdfs:///credit_card_analytics/exports/`)

CSV UTF-8 **có BOM**, phân cách `,`, dấu thập phân `.`, ngày ISO `yyyy-mm-dd` (kèm cột `txn_date` dd/mm/yyyy để hiển thị).
Trước khi tổng hợp: khử trùng theo `txn_id`, loại mọi dòng `is_fraud=true` còn sót.

Độ đo chung của mọi bảng `agg_*`: `txn_count`, `total_amount_usd`, `total_amount_vnd`, `refund_count`, `error_count`.

| File | Khóa |
|---|---|
| agg_by_merchant.csv | merchant_name (+ first_txn_date, last_txn_date, main_city) |
| agg_by_day.csv | txn_date_iso, txn_date, year, month, day, weekday |
| agg_by_month.csv | year, month, year_month |
| agg_by_year.csv | year |
| agg_merchant_by_month.csv | merchant_name, year, month, year_month |
| agg_by_city.csv | merchant_city, merchant_state |
| agg_by_hour.csv | hour |
| fraud_by_city.csv | merchant_city, merchant_state → fraud_count, fraud_amount_usd |
| transactions_valid.csv | Bảng fact giao dịch thành công (để Power BI tự lọc/slice) |
| transactions_fraud.csv | Giao dịch fraud đã bị loại |
| kpi_summary.csv | 1 dòng KPI tổng + tỷ giá và nguồn tỷ giá |
| export_manifest.json | Số dòng mỗi file, kết quả đối soát |

Ràng buộc đối soát (tự kiểm tra mỗi lần chạy): tổng `txn_count` / `total_amount_usd` / `total_amount_vnd` của mọi bảng `agg_*` bằng tổng của tập valid.

## 5. Quyết định nghiệp vụ đã áp dụng (cần nhóm xác nhận)

1. **Fraud**: chỉ `Is Fraud? = Yes` bị loại khỏi giao dịch thành công (đúng đề bài).
2. **Errors?** (Insufficient Balance, Bad PIN, …): *vẫn giữ* trong tập valid vì đề bài chỉ loại fraud; gắn `has_error` để Power BI lọc. Nếu nhóm coi giao dịch lỗi là không thành công, đổi quy tắc ở `transform.py` + `spark_streaming.py`.
3. **Số tiền âm**: giữ nguyên dấu (tổng là giá trị ròng), gắn `is_refund`.
4. **Tỷ giá cho dữ liệu lịch sử**: dùng tỷ giá *hiện tại* tại thời điểm xử lý (dataset 2002–2020 không có tỷ giá lịch sử). Mỗi bản ghi lưu `fx_rate`, `fx_source`, `fx_rate_at` để truy vết.
5. **Chống đếm trùng**: `txn_id` xác định + `dropDuplicates` trong micro-batch + khử trùng ở analytics.

## 6. Việc cần nhóm xác nhận

- [ ] TV1+TV2: schema message, key, chính sách at-least-once.
- [ ] TV2+TV3: đường dẫn HDFS, định dạng CSV (hay Parquet), checkpoint.
- [ ] TV3+TV4: danh sách file/cột cho Power BI, KPI, cơ chế refresh.
- [ ] Cả nhóm: quyết định nghiệp vụ ở mục 5.

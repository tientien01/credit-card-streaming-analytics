# Power BI — Tổng quan mô-đun

Power BI là phần trực quan hóa của đồ án **Credit Card Streaming Analytics**. Báo cáo đọc CSV giao dịch đã xử lý từ Hadoop HDFS, giúp người xem kiểm tra tổng giá trị VNĐ và số giao dịch thành công theo merchant và theo ngày, tháng, năm. Báo cáo cũng hỗ trợ phân tích fraud, giờ giao dịch, địa bàn và hoạt động người dùng.

- [Hướng dẫn sử dụng và bảng đối chiếu câu hỏi trong đề](powerbi-user-guide.md)
- [Báo cáo triển khai và kết quả kiểm chứng](powerbi-implementation-report.md)
- [Project Power BI để mở trong Desktop](../../powerbi/CreditCardAnalytics.pbip)
- [Hướng dẫn cấu hình WebHDFS và Power BI Service](../../powerbi/README.md)

## Vị trí trong hệ thống

```mermaid
flowchart LR
    A[CSV giao dịch gốc] --> B[Kafka]
    B --> C[Spark Streaming]
    C --> D[Hadoop HDFS]
    D --> E[Analytics xuất CSV]
    E --> F[Power BI Desktop / Service]
    G[Airflow] --> E
    G --> H[Refresh mô hình trên Power BI Service]
    H --> F
```

Spark xử lý giao dịch và quy đổi tiền. Mô-đun analytics khử trùng, đối soát và xuất CSV. Power BI đọc kết quả qua **WebHDFS** bằng Power Query, nhập dữ liệu vào mô hình rồi tính chỉ số theo bộ lọc của người xem. Bản demo trên Desktop đọc được CSV đã xuất trước đó. Lịch làm mới hằng ngày trên Service cần cấu hình gateway và thông tin kết nối của workspace. [Data contract](../../contracts/DATA_CONTRACT.md) · [DAG xuất CSV](../../airflow/dags/credit_card_daily.py) · [DAG refresh Power BI](../../powerbi/credit_card_powerbi_daily.py)

## Báo cáo gồm những gì?

| Trang | Mục đích |
|---|---|
| **Tổng quan** | Xem ba KPI chính, thời điểm xuất CSV, xu hướng VNĐ theo tháng và Top 10 merchant theo số giao dịch hoặc tổng VNĐ. |
| **Phân tích giao dịch** | Lọc merchant, drill-down **Năm → Tháng → Ngày**, đối chiếu số giao dịch và tổng VNĐ trong ma trận, xếp hạng thành phố theo giá trị. |
| **Rủi ro & vận hành** | Xem giờ cao điểm, ngưỡng bất thường, ngày thường/cuối tuần, fraud theo thành phố và merchant, giao dịch lớn, lỗi và giao dịch liên tiếp theo người dùng. |
| **Phân tích fraud** | So sánh số vụ và tỷ lệ fraud theo giờ, xu hướng số vụ theo tháng, phân bố theo bang. |
| **Chi tiết merchant** | Drill-through từ Top 10 hoặc ma trận để xem mã merchant, ngày đầu/cuối, KPI, biểu đồ và các dòng giao dịch trong phạm vi đã chọn. |

## Dữ liệu đi vào Power BI

Nguồn báo cáo là ba tệp trong `/credit_card_analytics/exports/` trên HDFS. `data/exports/` chứa bản xuất local phục vụ đối soát. [Đặc tả Analytics → Power BI](../../contracts/DATA_CONTRACT.md)

| CSV | Nội dung và cách dùng |
|---|---|
| `transactions_valid.csv` | Mỗi dòng là một giao dịch thuộc tập hợp lệ theo quy tắc nhóm. Dùng để đếm giao dịch thành công và cộng `amount_vnd`. |
| `transactions_fraud.csv` | Các giao dịch đã bị xác định fraud và tách khỏi tập hợp lệ. Dùng tính số vụ và tỷ lệ fraud. Tệp có tiêu đề cột kể cả khi không có dòng fraud. |
| `kpi_summary.csv` | Tệp đối soát có một dòng. Báo cáo dùng `generated_at` để hiển thị **CSV xuất lúc (UTC)**. KPI tương tác được tính trên các dòng giao dịch theo bộ lọc. |

Trong mô hình Import, bảng **Giao dịch** tập hợp hai CSV giao dịch và đánh dấu nhóm fraud. **Lịch** có một dòng mỗi ngày, nối với ngày giao dịch và cung cấp phân cấp **Năm → Tháng → Ngày**. **Xếp hạng** giữ lựa chọn chỉ tiêu cho Top 10. **Lần xuất dữ liệu** cung cấp thời điểm xuất CSV. [Mô hình Power BI](../../powerbi/CreditCardAnalytics.SemanticModel/model.bim)

Các trường người xem thường dùng gồm mã giao dịch `txn_id`, mã người dùng `user_id`, ngày `txn_date_iso`, giờ `txn_time`, mã merchant `merchant_name`, thành phố/bang, cờ lỗi `has_error` và giá trị `amount_vnd`. **Merchant được giữ dạng văn bản**, kể cả mã có dấu âm hoặc nhiều chữ số. Đây là mã trong dữ liệu mô phỏng. [Nguồn và đặc điểm bộ dữ liệu](../../data/DATASET_SOURCE.md)

## Quy ước chỉ số

| Chỉ số | Quy tắc tính |
|---|---|
| **Số giao dịch thành công** | Đếm các dòng thuộc tập giao dịch hợp lệ trong phạm vi lọc. Nhóm giữ giao dịch có `has_error` trong tập này nếu giao dịch không bị đánh dấu fraud. |
| **Tổng giá trị (VNĐ)** | Cộng `amount_vnd` của tập hợp lệ, giữ dấu âm của hoàn tiền. Đây là tổng ròng. Tỷ giá và số tiền đã được xử lý ở pipeline. |
| **Số giao dịch fraud / Tỷ lệ fraud** | Đếm dòng fraud. Tỷ lệ bằng số dòng fraud chia cho tổng dòng hợp lệ và fraud trong cùng phạm vi. Giao dịch bị reject nằm ngoài hai CSV. |
| **Giao dịch lớn** | Giao dịch thuộc tập hợp lệ, có `amount_vnd` từ 10.000.000 VNĐ trở lên. |
| **Giao dịch tiếp nối trong 5 phút** | Với từng người dùng, sắp theo thời điểm và mã giao dịch. Đếm các giao dịch cách giao dịch liền trước tối đa 5 phút. Một chuỗi ba giao dịch đáp ứng điều kiện tạo hai lượt tiếp nối. |
| **Trung bình giao dịch mỗi ngày** | Số giao dịch thành công chia cho số ngày lịch trong nhóm ngày thường hoặc cuối tuần ở kỳ đang lọc, bao gồm ngày có 0 giao dịch. |
| **Ngưỡng bất thường** | Giờ cao khi vượt trung bình cộng hai độ lệch chuẩn của 24 khung giờ. Cảnh báo tỷ lệ fraud yêu cầu nhóm có ít nhất 30 giao dịch và tỷ lệ từ gấp đôi tham chiếu. |

Các ngưỡng giờ, fraud, giá trị lớn và chuỗi 5 phút dùng để rà soát trong phạm vi đồ án. [Quy tắc dữ liệu của nhóm](../../contracts/DATA_CONTRACT.md)

# Báo cáo triển khai mô-đun Power BI

**Đồ án** Credit Card Streaming Analytics · CSC17106  
**Phạm vi** Mô-đun Power BI và tích hợp refresh sau khi xuất CSV  
**Mốc kiểm chứng** Dữ liệu kiểm tra trên Power BI Desktop ngày 12/12/2026, với thời điểm xuất CSV là **11:29:56 UTC**

[Tổng quan mô-đun](../../powerbi/README.md#vị-trí-trong-hệ-thống) · [Hướng dẫn sử dụng và đối chiếu câu hỏi trong đề](../../powerbi/README.md#trang-nào-trả-lời-câu-hỏi-nào)

## 1. Mục tiêu và sản phẩm

Mô-đun cung cấp báo cáo để xem tổng giá trị VNĐ và số lượng giao dịch thành công của từng merchant theo ngày, tháng, năm. Người xem có thể đi từ KPI toàn bộ phạm vi, xuống một kỳ thời gian, rồi tới các giao dịch của merchant đã chọn. Hai trang phân tích bổ sung hỗ trợ đọc các tín hiệu vận hành và fraud.

| Sản phẩm | Vai trò |
|---|---|
| [CreditCardAnalytics.pbip](../../powerbi/CreditCardAnalytics.pbip) | Điểm mở báo cáo trong Power BI Desktop. |
| [Định nghĩa báo cáo PBIR](../../powerbi/CreditCardAnalytics.Report/definition/report.json) | Bố cục, điều hướng, theme, bộ lọc và visual của năm trang. |
| [Mô hình Import](../../powerbi/CreditCardAnalytics.SemanticModel/model.bim) | Power Query đọc WebHDFS, bảng Lịch, quan hệ, phân cấp thời gian và các measure DAX. |
| [Refresh Power BI](../../src/analytics/powerbi_refresh.py) (task `refresh_powerbi` của DAG chính) | Sau khi DAG xuất CSV thành công, gửi yêu cầu refresh lên Power BI Service và theo dõi trạng thái của đúng yêu cầu. |
| [Hướng dẫn tích hợp và demo](../../powerbi/README.md) | Tham số WebHDFS, gateway, cấu hình Airflow và các bước nghiệm thu. |

## 2. Công việc đã triển khai

1. **Nguồn và mô hình dữ liệu.** Kết nối Power Query với WebHDFS để đọc `transactions_valid.csv`, `transactions_fraud.csv` và thời điểm xuất từ `kpi_summary.csv`. Chuẩn hóa kiểu ngày, giờ, số tiền và mã. Tạo bảng Lịch liên tục từ ngày giao dịch đầu đến ngày cuối trong nguồn. Bảng Lịch liên kết với fact theo ngày và hỗ trợ drill-down về tháng và ngày.
2. **Quy tắc tính chỉ số.** Định nghĩa DAX cho số giao dịch thành công, tổng giá trị VNĐ, số vụ/tỷ lệ fraud, giao dịch lớn, trung bình giao dịch mỗi ngày, ngưỡng bất thường và so sánh người dùng. Tiền VNĐ dùng giá trị đã quy đổi trong CSV. Số âm giữ nguyên dấu để tổng khớp thống kê của nhóm. [Data contract](../../contracts/DATA_CONTRACT.md)
3. **Giao diện báo cáo.** Đặt **Tổng quan** làm trang mặc định với KPI và Top 10 theo hai tiêu chí. Gộp thống kê theo năm, tháng, ngày vào **Phân tích giao dịch** bằng phân cấp thời gian và ma trận. Bổ sung **Rủi ro & vận hành**, **Phân tích fraud** và trang drill-through **Chi tiết merchant**. Dùng theme chung, hàng điều hướng nhất quán và bộ lọc khoảng ngày đồng bộ. Chi tiết merchant có bảng mã merchant và ngày đầu/cuối, KPI và bảng giao dịch.
4. **Tích hợp Airflow.** Ban đầu là DAG riêng `credit_card_powerbi_daily` chờ task `mark_powerbi_refresh` bằng `ExternalTaskSensor`. Khi chuyển sang Airflow 3.4 trong WSL (14/12/2026), phần refresh được gộp thành task cuối `refresh_powerbi` của DAG `credit_card_daily_analytics`, vì lần trigger tay trên Airflow 3 không có logical date để sensor so khớp. Logic gọi API và kiểm tra lịch sử đến khi đúng request có trạng thái `Completed` giữ nguyên. [DAG](../../airflow/dags/credit_card_daily.py) · [Refresh Power BI](../../src/analytics/powerbi_refresh.py)

## 3. Kết quả kiểm chứng

Đã tái tạo dữ liệu từ CSV gốc bằng mã chuẩn hóa hiện có và tỷ giá của snapshot, đối chiếu với các CSV xuất. Sau đó chạy **truy vấn DAX chỉ đọc trực tiếp trên mô hình Power BI Desktop**. Kết quả truy vấn được so sánh với phép tính độc lập trên CSV, gồm cả bộ lọc toàn kỳ và các mẫu lọc theo năm, ngày và merchant. Tổng cộng **19.963 dòng chi tiết** khớp giữa CSV và mô hình về mã giao dịch, merchant, người dùng, ngày giờ, thành phố/bang, VNĐ, trạng thái và dấu hiệu tiếp nối trong 5 phút.

| Nội dung | Kết quả của snapshot |
|---|---|
| **Phạm vi nguồn** | Từ **01/09/2002** đến **28/02/2020**; bảng Lịch có **6.390 ngày liên tục**. |
| **KPI toàn kỳ** | **19.936 giao dịch thành công**, **41.826.107.227 VNĐ**, **27 giao dịch fraud** trên tổng **19.963** dòng, tương ứng **0,13525%** hoặc **0,14%** khi làm tròn 2 chữ số thập phân. |
| **Giao dịch theo merchant và kỳ** | Kiểm tra cả số lượng lẫn giá trị trên **2.074** nhóm merchant × năm, **6.749** nhóm merchant × tháng và **17.346** nhóm merchant × ngày có giao dịch thành công. Các tổng theo kỳ khớp CSV. |
| **Xếp hạng và drill-through** | Top 10 khớp cho cả hai tiêu chí và khi đổi kỳ. Mẫu merchant `3527213246127876953` ngày **01/09/2002** cho **1 giao dịch**, **3.461.214 VNĐ**. Ngày đầu, ngày cuối và KPI trong phạm vi merchant cũng được đối chiếu. |
| **Giờ giao dịch và ngày trong tuần** | **06 giờ** có **9.255** giao dịch, vượt ngưỡng khoảng **4.580,67**. Trung bình **3,15** giao dịch mỗi ngày cuối tuần và **3,11** mỗi ngày thường. |
| **Fraud theo địa bàn và thời gian** | `ONLINE` có **15/1.317** giao dịch fraud, khoảng **1,14%**. **09 giờ** có **5/970**; **15 giờ** có **4/71**, khoảng **5,63%**. **11/2015** có **13/102**. |
| **Hoạt động người dùng và giao dịch lớn** | **574** giao dịch có lỗi, **1.074** lượt tiếp nối trong 5 phút, **219** giao dịch thành công từ 10 triệu VNĐ. |

Snapshot dùng tỷ giá cố định **25.812,618974 VNĐ/USD** để tái lập số liệu. Khi pipeline chạy với tỷ giá hoặc dữ liệu khác, cần đối soát với `kpi_summary.csv` hoặc manifest của lần xuất đó. [Manifest đối soát của repo](../../deliverables/evidence/airflow_export_manifest.json) · [Đặc điểm nguồn mô phỏng](../../data/DATASET_SOURCE.md)

### Cách tái kiểm tra KPI trong Desktop

Mở **DAX query view** khi mô hình đã nạp dữ liệu, chạy truy vấn sau và so kết quả với các CSV xuất của cùng lần chạy.

```dax
EVALUATE
ROW(
    "Giao dịch thành công", [Số giao dịch thành công],
    "Tổng VNĐ", [Tổng giá trị (VNĐ)],
    "Fraud đã loại", [Số giao dịch fraud],
    "Tỷ lệ fraud", [Tỷ lệ fraud],
    "Giao dịch có lỗi", [Số giao dịch có lỗi],
    "Tiếp nối trong 5 phút", [Giao dịch tiếp nối trong 5 phút],
    "Giao dịch lớn", [Số giao dịch từ 10 triệu VNĐ]
)
```

### Chạy lại kiểm thử tự động

Từ thư mục gốc repo, sau khi đã xuất dữ liệu, chạy:

```powershell
python -m pytest tests/integration/test_powerbi_exports.py -q -rs
```

Test đối soát schema, mã giao dịch, việc tách fraud, KPI và các bảng tổng hợp CSV. Mặc định test đọc `data/exports/`. Có thể đặt `POWERBI_EXPORT_DIR` nếu muốn dùng bản xuất khác. Trên bản clone mới chưa có CSV, các test này báo bỏ qua.

Để đối soát các giá trị mà visual lấy từ mô hình, mở đúng project trong **Power BI Desktop**, bấm **Refresh** và đợi nạp đúng snapshot CSV đang dùng. Tìm cổng Analysis Services của phiên Desktop đang mở. Trên Windows có thể lấy PID bằng `Get-Process msmdsrv` và đối chiếu cổng ở dòng `LISTENING` trong `netstat -ano -p tcp`. Sau đó đặt cổng vào biến môi trường và chạy lại test. Số cổng ví dụ bên dưới cần thay bằng cổng thực tế:

```powershell
$env:POWERBI_TEST_PORT = '65196'
python -m pytest tests/integration/test_powerbi_exports.py -q -rs
```

Khi có cổng, test gửi truy vấn DAX chỉ đọc để đối chiếu KPI và từng nhóm merchant × năm, tháng, ngày với CSV. Kiểm tra bố cục, nhãn và thao tác bấm trên visual thực hiện trong Desktop theo [hướng dẫn demo](../../powerbi/README.md#kịch-bản-demo-ngắn).

## 4. Đáp ứng đề và phạm vi nghiệm thu

| Hạng mục | Kết luận |
|---|---|
| **Power BI đọc CSV từ Hadoop** | Đã mở báo cáo và nạp CSV qua WebHDFS trên Power BI Desktop trong môi trường demo. |
| **Thống kê và hiển thị VNĐ, số lượng theo merchant và ngày/tháng/năm** | Đã triển khai trong ma trận, biểu đồ và drill-through. Các phép tính đã khớp bộ CSV đối soát. |
| **Airflow cập nhật Power BI hằng ngày** | Đã có DAG tích hợp và đã mô phỏng phản hồi API thành công/thất bại. **Chưa nghiệm thu refresh thật trên Power BI Service.** Cần workspace, gateway khi dùng HDFS nội bộ, quyền gọi API và một lần chạy có trạng thái `Completed` để chốt. |
| **Phân tích mở rộng (*)** | Có dữ liệu và visual cho giờ, merchant, thành phố, fraud, giao dịch lớn, chuỗi giao dịch và ngày thường/cuối tuần. Dữ liệu có một người dùng, nên chưa sử dụng được để so sánh giữa nhiều người. Phân tích quan hệ với dân số hoặc đặc điểm địa lý cần ghép thêm nguồn phù hợp. |

Các kết quả fraud giúp chọn điểm cần xem lại, chẳng hạn so khung giờ nhiều vụ với khung giờ có tỷ lệ cao rồi xem mẫu số trước khi mở rộng điều tra. Nên kiểm tra tín hiệu trên những kỳ hoặc mẫu người dùng khác trước khi đề xuất quy tắc chặn giao dịch. [Bản đồ câu hỏi trong đề](../../powerbi/README.md#trang-nào-trả-lời-câu-hỏi-nào)

# Báo cáo Power BI

Mở `CreditCardAnalytics.pbip` trong Power BI Desktop. Project gồm báo cáo PBIR và mô hình Import. Giữ hai thư mục `.Report` và `.SemanticModel` cạnh file `.pbip`.

## Đọc CSV từ Hadoop

1. Chạy pipeline và xuất CSV lên HDFS theo [hướng dẫn Airflow hiện có](../docs/modules/airflow.md). Báo cáo đọc `transactions_valid.csv` và `transactions_fraud.csv` tại `/credit_card_analytics/exports/`. Cả hai file phải có header, kể cả khi chưa có giao dịch fraud. KPI **CSV xuất lúc (UTC)** lấy cột `generated_at` trong `kpi_summary.csv` và hiển thị trạng thái chưa có thời điểm xuất nếu không đọc được file này.
2. Trong **Transform data → Edit parameters**, đặt `WebHdfsHost` theo địa chỉ NameNode nhìn thấy từ máy đang chạy Desktop, ví dụ `http://127.0.0.1:9870`, và `WebHdfsUser` theo tài khoản HDFS. Hai tham số dùng cho WebHDFS của môi trường lab trong repo. Với cấu hình lab không Kerberos, chọn **Anonymous** cho kết nối Web. Máy chạy Desktop và gateway phải truy cập được cả NameNode lẫn địa chỉ DataNode mà WebHDFS trả về khi mở file.
3. Khi Power Query hỏi **Privacy levels**, chọn **Organizational** cho kết nối HDFS nội bộ dùng chung và giữ kiểm tra quyền riêng tư bật.
4. Chọn **Close & Apply**, sau đó **Refresh** nếu dữ liệu chưa được nạp. Các kỳ trong báo cáo dùng ngày giao dịch, còn lịch Airflow điều khiển lúc làm mới nguồn dữ liệu.

Hai chỉ số chính chỉ dùng giao dịch trong `transactions_valid.csv`. Tiền VNĐ lấy từ cột `amount_vnd` mà pipeline đã quy đổi. Báo cáo cộng cả giao dịch hoàn tiền theo dấu gốc để khớp mã tổng hợp. Tỷ lệ fraud dùng số giao dịch fraud chia cho tổng số giao dịch hợp lệ và fraud trong cùng bộ lọc. Bản ghi bị reject nằm ngoài mẫu số vì hai CSV nguồn không chứa nhóm đó.

## Điều hướng và phân tích

Xem [hướng dẫn sử dụng và kịch bản demo](../docs/modules/powerbi-user-guide.md) để thao tác trực tiếp trên báo cáo.

- **Tổng quan** hiển thị tổng giao dịch thành công, tổng VNĐ, fraud đã loại, xu hướng theo tháng và Top 10 merchant. **Xếp hạng theo** đổi giữa tổng VNĐ và số giao dịch. Mặc định dùng tổng VNĐ. Merchant trùng chỉ số được phân thứ tự theo mã merchant để bảng xếp hạng vẫn có tối đa 10 mục.
- **Phân tích giao dịch** có bộ lọc Merchant, hai biểu đồ dùng phân cấp **Năm → Tháng → Ngày**, ma trận Merchant theo kỳ và bảng thành phố/bang. Bật chế độ drill-down ở đầu biểu đồ, chọn một năm, sau đó chọn tháng để xem từng ngày. Trong ma trận có thể mở cấp chi tiết theo từng merchant.
- **Chi tiết merchant** nhận bộ lọc khi chọn một thanh trong Top 10 hoặc một dòng merchant trong ma trận, rồi bấm **Xem chi tiết merchant**. Cũng có thể bấm chuột phải vào điểm dữ liệu và chọn **Drillthrough → Chi tiết merchant**. Kiểm tra tiêu đề merchant và khoảng ngày ở trang đích, sau đó dùng **Quay lại**. Trong chế độ chỉnh sửa Power BI Desktop, giữ **Ctrl** khi bấm nút điều hướng.
- **Rủi ro & vận hành** dùng cùng bộ lọc **Khoảng ngày** với hai trang chính. Trang này có số giao dịch theo giờ, cường độ ngày thường/cuối tuần, fraud theo merchant và thành phố, hoạt động người dùng và giao dịch lớn. Nút **Phân tích fraud** mở trang cùng tên với cùng khoảng ngày.
- **Phân tích fraud** có số vụ và tỷ lệ theo giờ, xu hướng số vụ theo tháng và bảng so sánh theo bang. Di chuột lên biểu đồ để xem mẫu số qua số giao dịch thành công và số vụ fraud, hoặc xem mức tỷ lệ tại điểm đó. Hàng bang trống gồm những bản ghi nguồn thiếu bang, trong đó có giao dịch `ONLINE`.

## Làm mới hằng ngày qua Airflow

1. Publish project từ Power BI Desktop vào workspace Power BI Service. Tạo và gán kết nối Web qua **on-premises data gateway** nếu WebHDFS nằm trong mạng nội bộ. Dùng địa chỉ NameNode truy cập được từ máy gateway, cập nhật tham số mô hình cho phù hợp và chạy thử **Refresh now** trong Service.
2. Cấp quyền cho ứng dụng Microsoft Entra gọi Power BI API theo thiết lập tenant và cho ứng dụng quyền ghi trên semantic model trong workspace. Cấu hình các biến dưới đây ở môi trường Airflow worker. Lấy secret từ kho bí mật hoặc biến môi trường phiên làm việc, không đưa secret vào Git.

   | Biến | Giá trị |
   |---|---|
   | `POWERBI_TENANT_ID` | Directory (tenant) ID |
   | `POWERBI_CLIENT_ID` | Application (client) ID |
   | `POWERBI_CLIENT_SECRET` | Giá trị client secret |
   | `POWERBI_WORKSPACE_ID` | ID workspace đã publish |
   | `POWERBI_DATASET_ID` | ID semantic model đã publish |

3. Đặt 5 biến trên trong môi trường chạy Airflow (WSL) trước khi khởi động, ví dụ `export POWERBI_TENANT_ID=...` rồi `bash scripts/airflow_wsl/start_airflow.sh`. Đặt `STORAGE_BACKEND=hdfs` và `HDFS_USER` như khi chạy Airflow (script đã đặt sẵn). [Hướng dẫn Airflow](../docs/modules/airflow.md)

4. Bật DAG `credit_card_daily_analytics`. Task cuối `refresh_powerbi` chỉ chạy sau khi CSV đã xuất và đối soát thành công trong cùng lần chạy, rồi gửi yêu cầu refresh và chỉ báo thành công khi lịch sử Power BI trả về `Completed` cho đúng request ID. Nếu thiếu một trong 5 biến, task được đánh dấu `skipped` và DAG vẫn thành công; khi đó mở Power BI Desktop và bấm **Refresh**. Muốn thử riêng phần API: `python -m src.analytics.powerbi_refresh`.

Tham khảo [định dạng dự án Power BI](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-report), [Web.Contents](https://learn.microsoft.com/en-us/powerquery-m/web-contents), [API refresh](https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/refresh-dataset-in-group) và [lịch sử refresh](https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/getrefreshhistoryingroup).

## Đối soát khi demo

Xem [báo cáo triển khai và kiểm chứng](../docs/modules/powerbi-implementation-report.md#3-kết-quả-kiểm-chứng) để chạy lại truy vấn DAX và kiểm thử đối soát CSV.

- Với đúng snapshot trong [manifest HDFS](../deliverables/evidence/airflow_export_manifest.json) và không chọn bộ lọc, kiểm tra KPI **19.936 giao dịch thành công** và **41.826.107.227 VNĐ**. Tổng fraud trong snapshot là **27**.
- Chọn một merchant và một khoảng ngày nhỏ. Trên **Phân tích giao dịch**, kiểm tra số dòng và tổng `amount_vnd` ở các cấp năm, tháng và ngày với `transactions_valid.csv`. Từ ma trận, drill-through sang **Chi tiết merchant** và xác nhận merchant lẫn khoảng ngày được giữ đúng.
- Đưa một giao dịch thành công mới có giá trị xác định qua pipeline, chờ DAG xuất CSV rồi xác nhận Power BI Service có refresh `Completed` và KPI tăng đúng theo dữ liệu mới.

## Phân tích mở rộng (*)

- **Theo giờ** cho biết khung giờ nhiều giao dịch. **Ngày thường và cuối tuần** dùng số giao dịch thành công chia cho số ngày lịch thuộc nhóm trong kỳ đang lọc, gồm cả ngày không có giao dịch. Tooltip hiển thị tổng số giao dịch và tổng VNĐ để đối chiếu.
- **Hoạt động người dùng** cho biết số lỗi, số fraud và số giao dịch nối tiếp trong vòng 5 phút so với giao dịch trước của cùng người dùng. Một chuỗi ba giao dịch liên tiếp đủ điều kiện cho ra hai giao dịch nối tiếp. Ngưỡng giao dịch lớn dùng trong báo cáo là **10 triệu VNĐ** và chỉ áp dụng cho giao dịch thành công.
- Cảnh báo giờ bật khi số giao dịch thành công của giờ đó vượt trung bình cộng hai độ lệch chuẩn của 24 khung giờ trong kỳ đang lọc. Cảnh báo tỷ lệ fraud bật khi nhóm có từ 30 giao dịch và tỷ lệ ít nhất gấp đôi tỷ lệ của phạm vi đang chọn. Trang người dùng đánh dấu số lỗi và số fraud vượt trung bình của những người dùng trong phạm vi đang chọn. Các ngưỡng dùng để rà soát dữ liệu trong demo.
- Bảng thành phố và bang cho phép so sánh theo địa bàn. Phân tích liên hệ với dân số cần nguồn dân số và khóa địa lý được xác minh. Hai CSV của pipeline hiện chỉ cung cấp thành phố và bang cho phần phân tích này.
- Với snapshot 19.963 giao dịch, khung 09 giờ có nhiều vụ fraud nhất (5/970), còn 15 giờ có 4/71, tức khoảng 5,63%. Tháng 11/2015 có 13 giao dịch fraud trên tổng số 102 giao dịch. Đây là các điểm để rà soát nguyên nhân theo merchant hoặc địa bàn. Khi so sánh tỷ lệ, đọc cùng số vụ và tổng quan sát vì dữ liệu chỉ có 27 vụ fraud và một người dùng mô phỏng.
- Khi thấy nhiều giao dịch nối tiếp kèm fraud hoặc lỗi, có thể đề xuất cảnh báo theo tần suất và rà soát theo merchant/khung giờ. Kiểm tra tín hiệu trên các kỳ khác trước khi sử dụng cho quyết định chặn giao dịch.

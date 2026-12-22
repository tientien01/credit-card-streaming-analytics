# Báo cáo Power BI

Power BI là phần trực quan hóa của đồ án **Credit Card Streaming Analytics**. Báo cáo đọc CSV giao dịch đã xử lý từ Hadoop HDFS, giúp người xem kiểm tra tổng giá trị VNĐ và số giao dịch thành công theo merchant và theo ngày, tháng, năm. Báo cáo cũng hỗ trợ phân tích fraud, giờ giao dịch, địa bàn và hoạt động người dùng.

Mở [CreditCardAnalytics.pbip](CreditCardAnalytics.pbip) trong Power BI Desktop. Project gồm báo cáo PBIR và mô hình Import. Giữ hai thư mục `CreditCardAnalytics.Report` và `CreditCardAnalytics.SemanticModel` cạnh file `.pbip`.

- [Nạp dữ liệu từ Hadoop](#đọc-csv-từ-hadoop)
- [Các thao tác trong Power BI Desktop](#điều-hướng-và-xem-dữ-liệu)
- [Đối chiếu câu hỏi trong đề và kịch bản demo](#trang-nào-trả-lời-câu-hỏi-nào)
- [Cấu hình refresh qua Airflow](#làm-mới-hằng-ngày-qua-airflow)
- [Báo cáo triển khai và kết quả kiểm chứng](../docs/modules/powerbi-implementation-report.md)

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

Spark xử lý giao dịch và quy đổi tiền. Mô-đun analytics khử trùng, đối soát và xuất CSV. Power BI đọc kết quả qua **WebHDFS** bằng Power Query, nhập dữ liệu vào mô hình rồi tính chỉ số theo bộ lọc của người xem. Bản demo trên Desktop đọc được CSV đã xuất trước đó. Lịch làm mới hằng ngày trên Service cần cấu hình gateway và thông tin kết nối của workspace. [Data contract](../contracts/DATA_CONTRACT.md) · [DAG xuất CSV](../airflow/dags/credit_card_daily.py) · [Refresh Power BI](../src/analytics/powerbi_refresh.py)

## Đọc CSV từ Hadoop

1. Chạy Kafka, Spark và HDFS theo [hướng dẫn cài đặt](../docs/setup.md), rồi xuất CSV lên HDFS theo [hướng dẫn Airflow](../docs/modules/airflow.md).
2. Trong Power BI Desktop, vào **Home → Transform data → Edit parameters**. Đặt `WebHdfsHost` theo địa chỉ NameNode mà máy chạy Desktop truy cập được, ví dụ `http://127.0.0.1:9870`. Đặt `WebHdfsUser` theo tài khoản HDFS. Với WebHDFS lab không dùng Kerberos, chọn **Anonymous** nếu Desktop hỏi phương thức xác thực. Máy chạy Desktop và gateway phải truy cập được cả NameNode và địa chỉ DataNode mà WebHDFS trả về khi mở file.
3. Khi Power Query hỏi **Privacy levels**, chọn **Organizational** cho kết nối HDFS nội bộ dùng chung và giữ kiểm tra quyền riêng tư bật.
4. Chọn **Close & Apply** nếu đã thay đổi Power Query. Chọn **Home → Refresh** nếu chưa có dữ liệu đã nạp hoặc cần lấy CSV mới, rồi chờ KPI hiển thị. Nhấn **Ctrl+S** sau khi áp dụng và nạp hoàn tất. Nếu Desktop hỏi nâng cấp sang TMDL, chọn **Don’t upgrade** để lưu theo định dạng `model.bim` của repo.

Thẻ **CSV xuất lúc (UTC)** hiển thị thời điểm xuất CSV, còn bộ lọc **Khoảng ngày** dùng ngày giao dịch. Nếu Power BI không đọc được thời điểm xuất, thẻ báo chưa có thời điểm xuất. Giữ header ở cả hai CSV giao dịch, kể cả khi chưa có giao dịch fraud.

Có thể kiểm tra tệp HDFS từ PowerShell nếu báo cáo chưa tải. Đặt `HDFS_USER` theo tài khoản HDFS trước khi chạy.

```powershell
$url = "http://127.0.0.1:9870/webhdfs/v1/credit_card_analytics/exports/transactions_valid.csv?op=OPEN&user.name=$env:HDFS_USER"
curl.exe --fail --location $url | Select-Object -First 2
```

## Dữ liệu đi vào Power BI

Nguồn báo cáo là ba tệp trong `/credit_card_analytics/exports/` trên HDFS. `data/exports/` chứa bản xuất local phục vụ đối soát. [Đặc tả Analytics → Power BI](../contracts/DATA_CONTRACT.md)

| CSV | Nội dung và cách dùng |
|---|---|
| `transactions_valid.csv` | Mỗi dòng là một giao dịch thuộc tập hợp lệ theo quy tắc nhóm. Dùng để đếm giao dịch thành công và cộng `amount_vnd`. |
| `transactions_fraud.csv` | Các giao dịch đã bị xác định fraud và tách khỏi tập hợp lệ. Dùng tính số vụ và tỷ lệ fraud. Tệp có tiêu đề cột kể cả khi không có dòng fraud. |
| `kpi_summary.csv` | Tệp đối soát có một dòng. Báo cáo dùng `generated_at` để hiển thị **CSV xuất lúc (UTC)**. KPI tương tác được tính trên các dòng giao dịch theo bộ lọc. |

Trong mô hình Import, bảng **Giao dịch** tập hợp hai CSV giao dịch và đánh dấu nhóm fraud. **Lịch** có một dòng mỗi ngày, nối với ngày giao dịch và cung cấp phân cấp **Năm → Tháng → Ngày**. **Xếp hạng** giữ lựa chọn chỉ tiêu cho Top 10. **Lần xuất dữ liệu** cung cấp thời điểm xuất CSV. [Mô hình Power BI](CreditCardAnalytics.SemanticModel/model.bim)

Các trường người xem thường dùng gồm mã giao dịch `txn_id`, mã người dùng `user_id`, ngày `txn_date_iso`, giờ `txn_time`, mã merchant `merchant_name`, thành phố/bang, cờ lỗi `has_error` và giá trị `amount_vnd`. **Merchant được giữ dạng văn bản**, kể cả mã có dấu âm hoặc nhiều chữ số. Đây là mã trong dữ liệu mô phỏng. [Nguồn và đặc điểm bộ dữ liệu](../data/DATASET_SOURCE.md)

## Báo cáo gồm những gì?

| Trang | Mục đích |
|---|---|
| **Tổng quan** | Xem ba KPI chính, thời điểm xuất CSV, xu hướng VNĐ theo tháng và Top 10 merchant theo số giao dịch hoặc tổng VNĐ. |
| **Phân tích giao dịch** | Lọc merchant, drill-down **Năm → Tháng → Ngày**, đối chiếu số giao dịch và tổng VNĐ trong ma trận, xếp hạng thành phố theo giá trị. |
| **Rủi ro & vận hành** | Xem giờ cao điểm, ngưỡng bất thường, ngày thường/cuối tuần, fraud theo thành phố và merchant, giao dịch lớn, lỗi và giao dịch liên tiếp theo người dùng. |
| **Phân tích fraud** | So sánh số vụ và tỷ lệ fraud theo giờ, xu hướng số vụ theo tháng, phân bố theo bang. |
| **Chi tiết merchant** | Drill-through từ Top 10 hoặc ma trận để xem mã merchant, ngày đầu/cuối, KPI, biểu đồ và các dòng giao dịch trong phạm vi đã chọn. |

## Điều hướng và xem dữ liệu

| Bạn muốn xem | Thao tác |
|---|---|
| **Chỉ số toàn kỳ** | Mở **Tổng quan**, mở rộng **Khoảng ngày** về toàn bộ phạm vi và bỏ chọn điểm dữ liệu đang lọc. Với snapshot đối soát, KPI là **19.936 giao dịch thành công**, **41.826.107.227 VNĐ**, **27 fraud đã loại**. |
| **Một khoảng thời gian** | Nhập ngày đầu/ngày cuối hoặc kéo hai đầu thanh **Khoảng ngày**. Bộ lọc được đồng bộ giữa **Tổng quan**, **Phân tích giao dịch**, **Rủi ro & vận hành** và **Phân tích fraud**. Kiểm tra các ngày hiển thị vì hình thức tháng/ngày có thể theo thiết lập vùng của Desktop. |
| **Một merchant** | Vào **Phân tích giao dịch**, tìm mã trong **Mã merchant**. Các chuỗi chữ số dài trong bộ lọc là mã merchant. Nếu muốn bỏ lọc, dùng biểu tượng xóa lựa chọn của slicer. |
| **Từ năm xuống ngày** | Ở biểu đồ **Tổng VNĐ** hoặc **Số giao dịch**, bật drill-down trên đầu visual, chọn năm rồi chọn tháng. Dùng nút drill-up để quay lại. Ma trận cũng có thể mở từng cấp dưới của merchant. |
| **Merchant đứng đầu** | Trên **Tổng quan**, đổi **Xếp hạng theo** giữa tổng VNĐ và số giao dịch. Top 10 được tính trong kỳ đang lọc. Hai merchant bằng điểm được phân thứ tự theo mã để giữ tối đa 10 mục. |
| **Giao dịch cụ thể của merchant** | Chọn cột/thanh merchant ở Top 10 hoặc dòng merchant trong ma trận, rồi chọn **Drillthrough → Chi tiết merchant** bằng chuột phải, hoặc dùng nút **Xem chi tiết merchant**. Kiểm tra **Mã merchant**, **Ngày giao dịch đầu**, **Ngày giao dịch cuối** và đọc từng dòng trong bảng giao dịch. Dùng **Quay lại** để trở về. |
| **Phân tích sâu fraud** | Từ **Rủi ro & vận hành** chọn **Phân tích fraud**. So số vụ theo giờ với tỷ lệ theo giờ, xem xu hướng tháng và so sánh bang. Rê chuột lên biểu đồ để xem tooltip; đọc số vụ cùng tổng số quan sát khi so sánh tỷ lệ. |

Trong chế độ chỉnh sửa Power BI Desktop, giữ **Ctrl** khi bấm nút điều hướng. Các thẻ KPI có thể rút gọn số theo nghìn hoặc tỷ tùy cách hiển thị. Dùng bảng chi tiết hoặc CSV để đối chiếu giá trị đầy đủ.

Mặc định Top 10 xếp theo tổng VNĐ. Hàng bang trống gồm các bản ghi nguồn thiếu bang, trong đó có giao dịch `ONLINE`.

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

Các ngưỡng giờ, fraud, giá trị lớn và chuỗi 5 phút dùng để rà soát trong phạm vi đồ án. [Quy tắc dữ liệu của nhóm](../contracts/DATA_CONTRACT.md)

Tiền VNĐ lấy từ cột `amount_vnd`. Cảnh báo giờ lấy trung bình và độ lệch chuẩn trên 24 khung giờ trong kỳ đang lọc. Ở phần **Ngày thường và cuối tuần**, tooltip hiển thị tổng số giao dịch và tổng VNĐ để đối chiếu. Trang **Người dùng** đánh dấu số lỗi và số fraud vượt trung bình của những người dùng trong phạm vi đang chọn.

## Trang nào trả lời câu hỏi nào?

Yêu cầu tối thiểu về **số giao dịch và tổng giá trị theo merchant, ngày, tháng, năm** được kiểm tra ở **Phân tích giao dịch → ma trận Merchant và kỳ giao dịch**. **Tổng quan** giúp mở đầu phần trình bày, còn **Chi tiết merchant** cho phép truy lại các dòng tạo thành một kết quả. [Yêu cầu đồ án](../docs/requirements.md)

| Câu phân tích (*) | Trang và cách đọc | Phạm vi trả lời |
|---|---|---|
| **1. Giờ nào nhiều giao dịch nhất? Có giờ bất thường không?** | **Rủi ro & vận hành → Khung giờ giao dịch và ngưỡng bất thường**. Tìm đỉnh và so với đường tham chiếu. | Có số theo giờ và ngưỡng rà soát. |
| **2. Thành phố nào có giá trị cao nhất? Có liên hệ với dân số hoặc vị trí không?** | **Phân tích giao dịch → Thành phố theo tổng giá trị (VNĐ)**. Đọc thành phố cùng bang; `ONLINE` là nhóm giao dịch trực tuyến. | Có xếp hạng và phân nhóm địa bàn. Muốn kiểm tra tương quan dân số hoặc khoảng cách địa lý cần dữ liệu bổ sung. |
| **3. Merchant nào có số lượng hoặc giá trị cao nhất?** | **Tổng quan → Top 10 merchant**. Đổi tiêu chí xếp hạng; dùng ma trận ở **Phân tích giao dịch** để xem ngoài Top 10. | Có cả hai chỉ số. |
| **4. Thành phố hoặc merchant nào có tỷ lệ fraud cao bất thường?** | **Rủi ro & vận hành → Fraud theo thành phố / Fraud theo merchant**. Đọc số vụ, tỷ lệ, mốc tham chiếu và cột cảnh báo. | Có cảnh báo theo ngưỡng và cỡ mẫu tối thiểu. |
| **5. Người dùng nào giao dịch liên tiếp trong thời gian ngắn?** | **Rủi ro & vận hành → Người dùng**. Xem cột tiếp nối trong 5 phút. | Tính được chuỗi của người dùng 0. File hiện có một người dùng. |
| **6. Giao dịch lớn xảy ra khi nào và ở đâu?** | **Rủi ro & vận hành → Giao dịch từ 10 triệu VNĐ**. So sánh số lượng theo giờ, thành phố và bang. | Có số lượng theo giờ và địa bàn. |
| **7. Fraud có xu hướng theo giờ, merchant hoặc thành phố không?** | **Phân tích fraud** cho số vụ/tỷ lệ theo giờ, xu hướng tháng và số liệu theo bang. Xem chi tiết theo merchant và thành phố tại **Rủi ro & vận hành**. | Có các chiều giờ, tháng, merchant và địa bàn. Đọc tỷ lệ kèm cỡ mẫu. |
| **8. Ngày thường khác cuối tuần thế nào?** | **Rủi ro & vận hành → Ngày thường và cuối tuần**. So giao dịch trung bình mỗi ngày và dùng tooltip để xem tổng. | Có, chỉ số trung bình đã tính đến số ngày khác nhau giữa hai nhóm. |
| **9. Người dùng nào có lỗi hoặc fraud nhiều hơn trung bình?** | **Rủi ro & vận hành → Người dùng**. Xem số lỗi, fraud và các cột vượt trung bình. | Công thức đã có. Kết luận so sánh giữa người dùng cần dữ liệu nhiều người. |
| **10. Đề xuất cải tiến hệ thống?** | Dựa trên **Rủi ro & vận hành** và **Phân tích fraud** để chọn khung giờ, merchant hoặc địa bàn cần rà soát. | Báo cáo cung cấp bằng chứng để trình bày đề xuất. Ví dụ rà soát merchant có tỷ lệ cao và đủ số quan sát. |

## Kịch bản demo ngắn

1. **Tổng quan:** đọc KPI toàn kỳ và đổi Top 10 từ tổng VNĐ sang số giao dịch.
2. **Phân tích giao dịch:** lọc merchant `3527213246127876953` và ngày **01/09/2002**. Kết quả kiểm chứng là **1 giao dịch, 3.461.214 VNĐ**. Mở cấp năm, tháng rồi ngày trong biểu đồ hoặc ma trận.
3. **Chi tiết merchant:** drill-through và đối chiếu mã merchant, thời gian, thành phố và giá trị của dòng giao dịch. Quay lại trang nguồn.
4. **Rủi ro & vận hành → Phân tích fraud:** mở lại toàn kỳ, so **09 giờ** có nhiều vụ nhất (**5/970**) với **15 giờ** có tỷ lệ cao hơn (**4/71**, khoảng **5,63%**).
5. **Nếu demo tích hợp Airflow:** sau khi xuất thêm một giao dịch hợp lệ, kiểm tra refresh **Completed** trên Power BI Service. Đối chiếu số giao dịch và tổng VNĐ trước/sau. [Kịch bản cấu hình và refresh](#làm-mới-hằng-ngày-qua-airflow)

## Đối soát khi demo

Xem [báo cáo triển khai và kiểm chứng](../docs/modules/powerbi-implementation-report.md#3-kết-quả-kiểm-chứng) để chạy lại truy vấn DAX và kiểm thử đối soát CSV.

- Với đúng snapshot trong [manifest HDFS](../deliverables/evidence/airflow_export_manifest.json) và không chọn bộ lọc, kiểm tra KPI **19.936 giao dịch thành công** và **41.826.107.227 VNĐ**. Tổng fraud trong snapshot là **27**.
- Chọn một merchant và một khoảng ngày nhỏ. Trên **Phân tích giao dịch**, kiểm tra số dòng và tổng `amount_vnd` ở các cấp năm, tháng và ngày với `transactions_valid.csv`. Từ ma trận, drill-through sang **Chi tiết merchant** và xác nhận merchant lẫn khoảng ngày được giữ đúng.
- Đưa một giao dịch thành công mới có giá trị xác định qua pipeline, chờ DAG xuất CSV rồi xác nhận Power BI Service có refresh `Completed` và KPI tăng đúng theo dữ liệu mới.

Trong cùng snapshot, tháng 11/2015 có **13 giao dịch fraud trên 102 giao dịch**. Khi so sánh tỷ lệ fraud giữa nhóm merchant, địa bàn hoặc khung giờ, đọc cùng số vụ và mẫu số vì nguồn chỉ có 27 vụ fraud và một người dùng mô phỏng. Nếu dùng số liệu để đề xuất cảnh báo theo tần suất, kiểm tra tín hiệu trên những kỳ khác trước khi đề xuất quy tắc chặn giao dịch.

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

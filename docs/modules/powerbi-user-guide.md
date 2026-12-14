# Hướng dẫn sử dụng báo cáo Power BI

[Tổng quan mô-đun](powerbi.md) · [Báo cáo triển khai và kiểm chứng](powerbi-implementation-report.md) · [Mở project PBIP](../../powerbi/CreditCardAnalytics.pbip)

## 1. Mở báo cáo và nạp dữ liệu

1. Mở `powerbi/CreditCardAnalytics.pbip` trong Power BI Desktop. Giữ hai thư mục `CreditCardAnalytics.Report` và `CreditCardAnalytics.SemanticModel` cạnh file `.pbip`.
2. Bảo đảm Hadoop đang chạy và đã có CSV trong `/credit_card_analytics/exports/`. Trong **Home → Transform data → Edit parameters**, đặt `WebHdfsHost` theo NameNode, ví dụ `http://127.0.0.1:9870`, và `WebHdfsUser` theo người dùng HDFS trên máy.
3. Với WebHDFS lab không Kerberos, chọn **Anonymous** nếu Desktop hỏi phương thức xác thực. Khi thấy **Privacy levels**, chọn **Organizational** cho nguồn HDFS nội bộ. Máy chạy Desktop cần truy cập được cả NameNode và DataNode khi WebHDFS chuyển hướng.
4. Chọn **Close & Apply** nếu có thay đổi Power Query. Bấm **Home → Refresh** để lấy CSV hiện tại và đợi KPI hiển thị. Nhấn **Ctrl+S** sau khi áp dụng và nạp hoàn tất. Nếu Desktop hỏi nâng cấp sang TMDL, chọn **Don’t upgrade** để lưu theo định dạng `model.bim` của repo.
5. Khi cần dữ liệu mới hơn hoặc mở project trên máy chưa có bộ nhớ đệm, bấm **Refresh**. Thẻ **CSV xuất lúc (UTC)** trên Tổng quan là thời điểm nguồn xuất tệp, còn khoảng ngày trong bộ lọc là ngày giao dịch. [Chi tiết kết nối, gateway và Airflow](../../powerbi/README.md)

Có thể kiểm tra tệp HDFS từ PowerShell nếu báo cáo chưa tải. Đặt `HDFS_USER` theo tài khoản HDFS trước khi chạy.

```powershell
$url = "http://127.0.0.1:9870/webhdfs/v1/credit_card_analytics/exports/transactions_valid.csv?op=OPEN&user.name=$env:HDFS_USER"
curl.exe --fail --location $url | Select-Object -First 2
```

## 2. Điều hướng và xem dữ liệu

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

## 3. Trang nào trả lời câu hỏi nào?

Yêu cầu tối thiểu về **số giao dịch và tổng giá trị theo merchant, ngày, tháng, năm** được kiểm tra ở **Phân tích giao dịch → ma trận Merchant và kỳ giao dịch**. **Tổng quan** giúp mở đầu phần trình bày, còn **Chi tiết merchant** cho phép truy lại các dòng tạo thành một kết quả. [Yêu cầu đồ án](../requirements.md)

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

## 4. Kịch bản demo ngắn

1. **Tổng quan:** đọc KPI toàn kỳ và đổi Top 10 từ tổng VNĐ sang số giao dịch.
2. **Phân tích giao dịch:** lọc merchant `3527213246127876953` và ngày **01/09/2002**. Kết quả kiểm chứng là **1 giao dịch, 3.461.214 VNĐ**. Mở cấp năm, tháng rồi ngày trong biểu đồ hoặc ma trận.
3. **Chi tiết merchant:** drill-through và đối chiếu mã merchant, thời gian, thành phố và giá trị của dòng giao dịch. Quay lại trang nguồn.
4. **Rủi ro & vận hành → Phân tích fraud:** mở lại toàn kỳ, so **09 giờ** có nhiều vụ nhất (**5/970**) với **15 giờ** có tỷ lệ cao hơn (**4/71**, khoảng **5,63%**).
5. **Nếu demo tích hợp Airflow:** sau khi xuất thêm một giao dịch hợp lệ, kiểm tra refresh **Completed** trên Power BI Service. Đối chiếu số giao dịch và tổng VNĐ trước/sau. [Kịch bản cấu hình và refresh](../../powerbi/README.md)

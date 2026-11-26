# Yêu cầu đồ án

Nguồn: [Đề bài thực hành #9–#10 (HD10)](https://drive.google.com/file/d/1ipIIyiH6xGhnHYcr4LIxtVtADncDPzfc/view).

## Yêu cầu tối thiểu

1. Kafka đọc từng dòng CSV và gửi lên topic định nghĩa trước theo khoảng thời gian ngẫu nhiên 1–5 giây.
2. Spark Streaming nhận giao dịch, lọc fraud, biến đổi dữ liệu và quy đổi VNĐ với tỷ giá cập nhật; dùng API và Web Scraping dự phòng khi API lỗi.
3. Hadoop lưu dữ liệu sau xử lý để thống kê và trực quan hóa.
4. Power BI đọc dữ liệu CSV từ Hadoop, thống kê tổng giá trị và số lượng giao dịch theo merchant, ngày, tháng và năm.
5. Airflow lập lịch để dữ liệu Power BI được cập nhật mỗi ngày.

Giao dịch `Is Fraud? = Yes` không được tính là giao dịch thành công. Giao dịch hợp lệ cần lưu thông tin thẻ, ngày `dd/mm/yyyy`, thời gian `hh:mm:ss`, merchant, thành phố và số tiền VNĐ.

## Phân tích thời gian thực (*)

Xem 10 câu hỏi phân tích tại mục IV của đề bài, gồm thời điểm, thành phố, merchant, fraud, chuỗi giao dịch, giao dịch giá trị lớn, ngày thường/cuối tuần, lỗi theo người dùng và đề xuất cải tiến.

## Quyết định cần chốt

- Schema Kafka và dữ liệu HDFS/CSV thống kê.
- Cách giữ dữ liệu fraud riêng nếu thực hiện các phân tích fraud.
- Quy tắc chọn tỷ giá cho dữ liệu lịch sử.
- Cơ chế chống đếm trùng và cập nhật Power BI thực tế.

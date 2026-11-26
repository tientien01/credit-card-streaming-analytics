# Quy tắc cộng tác (đề xuất)

- Dùng một repository chung; `main` là nhánh tích hợp.
- Mỗi đầu việc có branch riêng, ví dụ `feat/K03-kafka-producer`.
- Trước khi bắt đầu: `git switch main`, `git pull origin main`, sau đó tạo branch.
- Commit nhỏ, rõ nội dung; mở Pull Request và nhờ ít nhất một thành viên review.
- Thay đổi data contract cần người cung cấp và người sử dụng dữ liệu đồng ý.
- Không commit `.env`, dữ liệu nguồn, checkpoint, log hoặc video lớn.
- Chỉ đánh dấu hoàn thành khi có kiểm thử phù hợp và hướng dẫn chạy.

## Kiểm thử

- `tests/unit/`: từng chức năng.
- `tests/integration/`: giao tiếp Kafka–Spark, Spark–HDFS và các interface khác.
- `tests/e2e/`: pipeline đầy đủ.

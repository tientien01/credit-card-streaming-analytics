# Nguồn dữ liệu

> **Đây là dữ liệu TỔNG HỢP (synthetic), không phải giao dịch thẻ thật.** Dữ liệu được IBM sinh ra bằng mô phỏng
> đa tác tử (multi-agent virtual world simulation); không chứa thông tin của khách hàng thật.

| Mục | Giá trị |
|---|---|
| File | `data/raw/User0_credit_card_transactions.csv` (không commit — `.gitignore`) |
| Kích thước | 1.899.258 byte; 19.964 dòng (1 header + 19.963 giao dịch) |
| SHA-256 | `61c4ed49a98bf924c5df0a740e1c415b91624c83821f8415bd8db34c2d6a0d3c` |
| Lấy về từ | Link Google Drive trong README của nhóm: https://drive.google.com/file/d/1H568_bffz3xeoKr91ubaQEl6cbhJ7xxQ/view (tải ngày 27/11/2026) |
| Nguồn gốc công khai | Kaggle — *Credit Card Transactions* (`ealtman2019/credit-card-transactions`, tạo bởi IBM): https://www.kaggle.com/datasets/ealtman2019/credit-card-transactions |
| Đối chiếu | Kaggle API liệt kê file `User0_credit_card_transactions.csv` dung lượng **1.899.258 byte** — trùng khớp từng byte về kích thước với file đã tải. Bộ đầy đủ trên Kaggle: `credit_card_transactions-ibm_v2.csv` (~2,35 GB, >20 triệu giao dịch, 2.000 người dùng tổng hợp). |
| Giấy phép | Trang Kaggle ghi license "Other (specified in description)"; phần mô tả chứa toàn văn **Apache License 2.0**. |
| Mô tả gốc | "more than 20 million transactions generated from a multi-agent virtual world simulation performed by IBM. The data covers 2000 (synthetic) consumers resident in the United States…" |
| Tài liệu sinh dữ liệu | Altman, E. (2019). *Synthesizing Credit Card Transactions*. arXiv:1910.03033 |
| Dự án liên quan | IBM TabFormer (Apache-2.0): https://github.com/IBM/TabFormer — Padhi et al., *Tabular Transformers for Modeling Multivariate Time Series*, ICASSP 2021 (arXiv:2011.01843) |

## Vì sao chọn

1. Đây chính là file nhóm đã chỉ định trong README và đề bài HD10 (cột `Is Fraud?`, merchant, city, amount…).
2. Có nguồn công khai truy vết được (Kaggle/IBM) và giấy phép rõ ràng (Apache 2.0).
3. Dữ liệu tổng hợp → không có rủi ro lộ dữ liệu thẻ thật, phù hợp đồ án học tập.
4. Kích thước nhỏ (19.963 dòng) đủ chạy end-to-end trên laptop; bộ đầy đủ 24M dòng có thể dùng sau để thử tải.

## Hồ sơ dữ liệu (đo trên file đã tải)

| Chỉ số | Giá trị |
|---|---|
| Số giao dịch | 19.963 |
| Fraud (`Is Fraud? = Yes`) | 27 |
| Số tiền âm | 650 |
| Dòng có `Errors?` | 574 |
| Giao dịch `ONLINE` (State rỗng) | 1.317 |
| Zip rỗng | 1.647 |
| Số thẻ | 5 (Card 0–4) |
| Số merchant | 552 (543 trong tập không fraud) |
| Khoảng thời gian | 01/09/2002 – 28/02/2020 |
| Dòng trùng lặp hoàn toàn | 0 |

## Tải lại

```powershell
curl.exe -L -o data/raw/User0_credit_card_transactions.csv "https://drive.google.com/uc?export=download&id=1H568_bffz3xeoKr91ubaQEl6cbhJ7xxQ"
(Get-FileHash data/raw/User0_credit_card_transactions.csv -Algorithm SHA256).Hash   # phải khớp SHA-256 ở trên
```
Hoặc tải từ Kaggle (cần tài khoản Kaggle).

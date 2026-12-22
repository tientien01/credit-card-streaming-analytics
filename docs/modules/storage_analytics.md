# Storage & Analytics (TV3) — `src/storage/`, `src/analytics/`

## Storage

`src/storage/adapters.py` cung cấp hai backend cùng giao diện (`mkdirs`, `write_bytes`, `read_bytes`, `list_files`, `exists`):

- `LocalStorage(root)` — ghi nguyên tử (file tạm + `os.replace`).
- `HdfsStorage(webhdfs_url, root)` — WebHDFS REST qua `requests`, không cần thư viện HDFS riêng; hỗ trợ ghi đè host DataNode trong redirect (`webhdfs_datanode_host`) để chạy được từ container và tránh DNS chậm. **Không có thao tác xóa**; mọi đường dẫn nằm dưới `hdfs_root`.

Spark ghi HDFS trực tiếp bằng `hdfs://localhost:9000/...` (Hadoop client trong PySpark).

```powershell
python -m src.storage.hdfs_setup      # tạo processed/{valid,fraud,rejected}, exports + kiểm tra ghi/đọc
```

## Analytics

| Lệnh | Mô tả |
|---|---|
| `python -m src.analytics.aggregate --storage hdfs --publish` | pandas: đọc processed từ HDFS, khử trùng, 11 bảng CSV → `data/exports/` + `/credit_card_analytics/exports/` |
| `python -m src.analytics.aggregate --storage local` | Như trên nhưng đọc `data/lake` |
| `scripts\run_spark_analytics.ps1` | PySpark: 4 bảng merchant/ngày/tháng/năm → `/credit_card_analytics/exports_spark/` + `data/exports/spark/` |
| `python scripts/reconcile_exports.py` | So từng dòng hai bản và so với CSV gốc → `deliverables/evidence/reconciliation.json` |

Mỗi lần chạy `aggregate` tự đối soát: tổng mọi bảng `agg_*` = tổng tập valid; sai lệch → thoát với lỗi.

Xem [cách chạy tổng hợp bằng PySpark và đối soát](../setup.md#tổng-hợp-bằng-pyspark-và-đối-soát) hoặc [cách chạy tự động qua Airflow](airflow.md).

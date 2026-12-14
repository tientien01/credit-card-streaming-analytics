"""DAG hằng ngày: tổng hợp dữ liệu đã xử lý trên HDFS/local -> xuất CSV cho Power BI -> đối soát -> đánh dấu refresh.

- Không chạy Kafka/Spark: phần streaming chạy liên tục bên ngoài Airflow (scripts/run_spark_stream.ps1).
- Storage lấy từ biến môi trường STORAGE_BACKEND (local|hdfs), mặc định theo configs/pipeline.yaml.
- Bước Power BI chỉ ghi file đánh dấu exports/_LAST_REFRESH.json. Refresh dataset trên Power BI Service
  (gateway hoặc REST API) CHƯA được triển khai — xem docs/modules/airflow.md.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = os.environ.get("PROJECT_ROOT", os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)


def _cfg():
    from src.common.config import load_config

    return load_config()


def check_inputs(**_):
    from src.storage.adapters import get_storage

    cfg = _cfg()
    if cfg["storage"]["backend"] == "hdfs" and not os.environ.get("HDFS_USER"):
        raise ValueError("Chưa đặt HDFS_USER (user sở hữu thư mục HDFS) — xem docs/modules/airflow.md")
    st = get_storage(cfg)
    files = st.list_files(cfg["storage"]["layout"]["valid"], ".csv")
    if not files:
        raise ValueError(f"Không có file processed/valid tại {st.uri()} — streaming chưa ghi dữ liệu.")
    return {"backend": st.backend, "valid_part_files": len(files)}


def aggregate_and_export(**_):
    from src.analytics.aggregate import run

    cfg = _cfg()
    summary = run(cfg["storage"]["backend"], publish=True, cfg=cfg)
    return {"kpi": json.loads(json.dumps(summary["kpi"], default=str)),
            "reconciliation_ok": summary["reconciliation"]["all_ok"]}


def verify_exports(ti, **_):
    result = ti.xcom_pull(task_ids="aggregate_and_export")
    if not result or not result["reconciliation_ok"]:
        raise ValueError("Đối soát tổng hợp thất bại")
    return result["kpi"]


def mark_powerbi_refresh(ti, ds, **_):
    from src.storage.adapters import get_storage

    cfg = _cfg()
    st = get_storage(cfg)
    payload = {"logical_date": ds, "written_at": datetime.utcnow().isoformat() + "Z",
               "kpi": ti.xcom_pull(task_ids="verify_exports"),
               "note": "Marker cho Power BI. Refresh trên Power BI Service chưa được tự động hóa."}
    data = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    st.write_bytes(f"{cfg['storage']['layout']['exports']}/_LAST_REFRESH.json", data)
    return payload


with DAG(
    dag_id="credit_card_daily_analytics",
    description="Tổng hợp giao dịch thẻ tín dụng hằng ngày và xuất CSV cho Power BI",
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    default_args={"owner": "tv3", "retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["credit-card", "analytics", "powerbi"],
) as dag:
    t1 = PythonOperator(task_id="check_inputs", python_callable=check_inputs)
    t2 = PythonOperator(task_id="aggregate_and_export", python_callable=aggregate_and_export)
    t3 = PythonOperator(task_id="verify_exports", python_callable=verify_exports)
    t4 = PythonOperator(task_id="mark_powerbi_refresh", python_callable=mark_powerbi_refresh)
    t1 >> t2 >> t3 >> t4

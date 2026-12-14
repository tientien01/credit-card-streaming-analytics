"""DAG hằng ngày: đọc dữ liệu đã xử lý trên HDFS -> tổng hợp -> xuất CSV cho Power BI -> đối soát -> refresh Power BI.

    check_inputs -> aggregate_and_export -> verify_exports -> mark_powerbi_refresh -> refresh_powerbi

- Airflow không chạy Kafka/Spark: phần streaming chạy liên tục bên ngoài (scripts/run_spark_stream.ps1).
- Chạy lại nhiều lần trong cùng ngày không cộng dồn: mỗi lần tính lại từ toàn bộ processed/valid,
  khử trùng theo txn_id và ghi đè CSV (xem docs/modules/airflow.md).
- refresh_powerbi gọi API Power BI Service khi có đủ biến POWERBI_*; nếu thiếu thì task được đánh dấu skipped.
- Viết cho Airflow 3.x (bản cài trong WSL theo lab), vẫn tương thích Airflow 2.x.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone

import pendulum

try:  # Airflow 3.x
    from airflow.sdk import DAG
except ImportError:  # Airflow 2.x
    from airflow import DAG
try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator
try:
    from airflow.sdk.exceptions import AirflowSkipException
except ImportError:
    from airflow.exceptions import AirflowSkipException

# realpath: file DAG thường được symlink vào ~/airflow/dags, cần trỏ về thư mục repo thật.
PROJECT_ROOT = os.environ.get("PROJECT_ROOT") or os.path.dirname(
    os.path.dirname(os.path.dirname(os.path.realpath(__file__))))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)


def _cfg():
    from src.common.config import load_config

    return load_config()


def check_inputs(**_):
    from src.storage.adapters import get_storage

    cfg = _cfg()
    if cfg["storage"]["backend"] == "hdfs" and not cfg["storage"].get("hdfs_user"):
        raise ValueError("Chưa đặt HDFS_USER (user sở hữu thư mục HDFS) — xem docs/modules/airflow.md")
    st = get_storage(cfg)
    files = st.list_files(cfg["storage"]["layout"]["valid"], ".csv")
    if not files:
        raise ValueError(f"Không có file processed/valid tại {st.uri()} — streaming chưa ghi dữ liệu.")
    return {"backend": st.backend, "source": st.uri(), "valid_part_files": len(files)}


def aggregate_and_export(**_):
    from src.analytics.aggregate import run

    cfg = _cfg()
    summary = run(cfg["storage"]["backend"], publish=True, cfg=cfg)
    return {"kpi": json.loads(json.dumps(summary["kpi"], default=str)),
            "reconciliation_ok": summary["reconciliation"]["all_ok"],
            "files": [{"file": f["file"], "rows": f["rows"]} for f in summary["files"]]}


def verify_exports(ti, **_):
    result = ti.xcom_pull(task_ids="aggregate_and_export")
    if not result or not result["reconciliation_ok"]:
        raise ValueError("Đối soát tổng hợp thất bại")
    return result["kpi"]


def mark_powerbi_refresh(ti, run_id, dag_run=None, logical_date=None, **_):
    """Ghi exports/_LAST_REFRESH.json. Airflow 3: lần trigger tay có thể không có logical_date."""
    from src.storage.adapters import get_storage

    cfg = _cfg()
    st = get_storage(cfg)
    run_after = getattr(dag_run, "run_after", None)
    payload = {"run_id": run_id,
               "logical_date": logical_date.isoformat() if logical_date else None,
               "run_after": run_after.isoformat() if run_after else None,
               "written_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
               "kpi": ti.xcom_pull(task_ids="verify_exports")}
    data = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    st.write_bytes(f"{cfg['storage']['layout']['exports']}/_LAST_REFRESH.json", data)
    return payload


def refresh_powerbi(**_):
    from src.analytics.powerbi_refresh import missing_settings, refresh_powerbi as do_refresh

    missing = missing_settings()
    if missing:
        raise AirflowSkipException("Bỏ qua refresh Power BI Service, thiếu biến: " + ", ".join(missing)
                                   + ". Mở Power BI Desktop và bấm Refresh để nạp CSV mới.")
    return do_refresh()


with DAG(
    dag_id="credit_card_daily_analytics",
    description="Tổng hợp giao dịch thẻ tín dụng hằng ngày, xuất CSV cho Power BI và refresh Power BI",
    start_date=pendulum.datetime(2026, 11, 1, tz="Asia/Ho_Chi_Minh"),
    schedule="@daily",  # 00:00 giờ Việt Nam
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "tv3",
                  "retries": int(os.environ.get("CC_DAG_RETRIES", "2")),
                  "retry_delay": timedelta(minutes=5)},
    tags=["credit-card", "analytics", "powerbi"],
) as dag:
    t1 = PythonOperator(task_id="check_inputs", python_callable=check_inputs)
    t2 = PythonOperator(task_id="aggregate_and_export", python_callable=aggregate_and_export)
    t3 = PythonOperator(task_id="verify_exports", python_callable=verify_exports)
    t4 = PythonOperator(task_id="mark_powerbi_refresh", python_callable=mark_powerbi_refresh)
    t5 = PythonOperator(task_id="refresh_powerbi", python_callable=refresh_powerbi,
                        retries=0, execution_timeout=timedelta(minutes=50))
    t1 >> t2 >> t3 >> t4 >> t5

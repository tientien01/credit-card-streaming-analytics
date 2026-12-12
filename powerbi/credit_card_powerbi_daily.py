"""Power BI refresh after the existing daily analytics DAG has published its CSVs."""

import os
import time
from datetime import datetime, timedelta
from uuid import UUID

import requests


def refresh_powerbi():
    tenant = UUID(os.environ["POWERBI_TENANT_ID"])
    workspace = UUID(os.environ["POWERBI_WORKSPACE_ID"])
    dataset = UUID(os.environ["POWERBI_DATASET_ID"])
    url = f"https://api.powerbi.com/v1.0/myorg/groups/{workspace}/datasets/{dataset}/refreshes"

    with requests.Session() as session:
        token = session.post(
            f"https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token",
            data={
                "grant_type": "client_credentials",
                "client_id": str(UUID(os.environ["POWERBI_CLIENT_ID"])),
                "client_secret": os.environ["POWERBI_CLIENT_SECRET"],
                "scope": "https://analysis.windows.net/powerbi/api/.default",
            },
            timeout=30,
        )
        token.raise_for_status()
        session.headers["Authorization"] = f"Bearer {token.json()['access_token']}"
        queued = session.post(url, json={"notifyOption": "NoNotification"}, timeout=30)
        queued.raise_for_status()
        location = queued.headers.get("Location", "").rstrip("/")
        request_id = queued.headers.get("x-ms-request-id") or location.rsplit("/", 1)[-1]
        if queued.status_code != 202 or not request_id:
            raise RuntimeError("Power BI did not return an accepted refresh request with a request ID.")

        deadline = time.monotonic() + 45 * 60
        while time.monotonic() < deadline:
            history = session.get(url, params={"$top": 20}, timeout=30)
            if history.status_code == 429:
                delay = history.headers.get("Retry-After", "30")
                time.sleep(min(int(delay), 120) if delay.isdecimal() else 30)
                continue
            history.raise_for_status()
            refresh = next(
                (entry for entry in history.json()["value"] if entry.get("requestId") == request_id),
                None,
            )
            if refresh:
                status = refresh["status"]
                if status == "Completed":
                    return {"request_id": request_id, "status": status}
                if status not in {"Unknown", "InProgress", "NotStarted"}:
                    raise RuntimeError(f"Power BI refresh {request_id} ended with status {status}.")
            time.sleep(30)
        raise TimeoutError(f"Power BI refresh {request_id} did not finish within 45 minutes.")


# Airflow is imported by the scheduler. The REST client can also run on its own for deployment checks.
if __name__ == "__main__":
    print(refresh_powerbi())
else:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.sensors.external_task import ExternalTaskSensor

    with DAG(
        dag_id="credit_card_powerbi_daily",
        description="Refresh the Power BI semantic model after the daily HDFS export",
        start_date=datetime(2026, 11, 1),
        schedule="@daily",
        catchup=False,
        max_active_runs=1,
        tags=["credit-card", "powerbi"],
    ) as dag:
        wait_for_exports = ExternalTaskSensor(
            task_id="wait_for_daily_exports",
            external_dag_id="credit_card_daily_analytics",
            external_task_id="mark_powerbi_refresh",
            failed_states=["failed", "upstream_failed"],
            skipped_states=["skipped"],
            check_existence=True,
            mode="reschedule",
            poke_interval=60,
            timeout=6 * 60 * 60,
        )
        refresh_model = PythonOperator(
            task_id="refresh_semantic_model",
            python_callable=refresh_powerbi,
            execution_timeout=timedelta(minutes=50),
            retries=0,
        )
        wait_for_exports >> refresh_model

"""Gửi yêu cầu refresh semantic model trên Power BI Service và chờ kết quả của đúng yêu cầu đó.

Được gọi ở task cuối của DAG `credit_card_daily_analytics`, sau khi CSV đã xuất lên HDFS.
Nếu chưa đặt đủ 5 biến POWERBI_* thì DAG bỏ qua task này (skipped), không báo lỗi.

    python -m src.analytics.powerbi_refresh       # thử riêng phần API

Biến môi trường: POWERBI_TENANT_ID, POWERBI_CLIENT_ID, POWERBI_CLIENT_SECRET,
POWERBI_WORKSPACE_ID, POWERBI_DATASET_ID (xem powerbi/README.md).
"""
from __future__ import annotations

import os
import time
from uuid import UUID

import requests

REQUIRED_ENV = ("POWERBI_TENANT_ID", "POWERBI_CLIENT_ID", "POWERBI_CLIENT_SECRET",
                "POWERBI_WORKSPACE_ID", "POWERBI_DATASET_ID")


def missing_settings() -> list[str]:
    """Các biến POWERBI_* còn thiếu. Danh sách rỗng nghĩa là đã cấu hình đủ."""
    return [k for k in REQUIRED_ENV if not os.environ.get(k)]


def refresh_powerbi() -> dict:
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


if __name__ == "__main__":
    missing = missing_settings()
    if missing:
        raise SystemExit("Thiếu biến môi trường: " + ", ".join(missing))
    print(refresh_powerbi())

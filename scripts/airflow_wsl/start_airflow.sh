#!/usr/bin/env bash
# Khởi động Airflow (api-server + scheduler + dag-processor) trong WSL:  bash scripts/airflow_wsl/start_airflow.sh
# Giữ cửa sổ này mở; Ctrl+C để dừng. Giao diện: http://localhost:8080
# Tài khoản: Airflow 3 in ra trong log lúc khởi động và lưu ở $AIRFLOW_HOME/simple_auth_manager_passwords.json.generated
# Cần HDFS trên Windows đang chạy (.\scripts\start_hdfs.ps1) trước khi trigger DAG.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
exec airflow standalone

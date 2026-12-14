#!/usr/bin/env bash
# Chạy MỘT LẦN trong WSL sau khi clone repo:  bash scripts/airflow_wsl/setup_airflow.sh
# - Kiểm tra Airflow đã cài theo lab (~/airflow_env), cài thêm thư viện DAG cần (pandas, pyyaml, requests).
# - Gắn DAG của repo vào ~/airflow/dags bằng symlink (không đổi dags_folder, không ảnh hưởng DAG lab khác).
# - Kiểm tra DAG import được.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

echo "== Airflow: $(airflow version 2>/dev/null | tail -1)"

echo "== Cài thư viện cho DAG vào $AIRFLOW_VENV"
# Bản pandas giống requirements.txt để kết quả tổng hợp khớp phía Windows.
PANDAS_PIN="$(grep -E '^pandas==' "$PROJECT_ROOT/requirements.txt" | awk '{print $1}')"
PKGS=("${PANDAS_PIN:-pandas}" pyyaml requests)
if python -c "import pandas, yaml, requests" 2>/dev/null; then
  echo "Đã có đủ pandas/pyyaml/requests."
elif command -v uv >/dev/null 2>&1 || [ -x "$HOME/.local/bin/uv" ]; then
  UV="$(command -v uv || echo "$HOME/.local/bin/uv")"
  "$UV" pip install --python "$AIRFLOW_VENV/bin/python" "${PKGS[@]}"
else
  python -m pip --version >/dev/null 2>&1 || python -m ensurepip --upgrade
  python -m pip install "${PKGS[@]}"
fi

echo "== Gắn DAG vào $AIRFLOW_HOME/dags"
mkdir -p "$AIRFLOW_HOME/dags"
ln -sfn "$PROJECT_ROOT/airflow/dags/credit_card_daily.py" "$AIRFLOW_HOME/dags/credit_card_daily.py"
ls -l "$AIRFLOW_HOME/dags/credit_card_daily.py"

echo "== Kiểm tra DAG"
airflow dags reserialize >/dev/null 2>&1 || true
ERRS="$(airflow dags list-import-errors 2>/dev/null || true)"
if echo "$ERRS" | grep -q "credit_card_daily"; then
  echo "$ERRS"
  echo "[LỖI] DAG import lỗi, xem chi tiết ở trên." >&2
  exit 1
fi
airflow dags list 2>/dev/null | grep -E "dag_id|credit_card_daily_analytics" || {
  echo "[LỖI] Airflow chưa thấy DAG credit_card_daily_analytics." >&2; exit 1; }
echo "OK. Tiếp theo: bash scripts/airflow_wsl/start_airflow.sh"

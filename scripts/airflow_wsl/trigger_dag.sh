#!/usr/bin/env bash
# Trigger thủ công DAG credit_card_daily_analytics, chờ xong, in trạng thái từng task và chụp snapshot CSV xuất.
# Cần start_airflow.sh đang chạy ở cửa sổ khác.
#   bash scripts/airflow_wsl/trigger_dag.sh                 # 1 lần
#   bash scripts/airflow_wsl/trigger_dag.sh 2               # 2 lần liên tiếp + so sánh (kiểm tra không đếm trùng)
# Kết quả: deliverables/evidence/airflow_wsl/<run_id>.json và rerun_compare.json
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh" >/dev/null
DAG=credit_card_daily_analytics
TIMES="${1:-1}"
OUT="$PROJECT_ROOT/deliverables/evidence/airflow_wsl"
mkdir -p "$OUT"
airflow dags unpause "$DAG" >/dev/null

snapshots=()
for i in $(seq 1 "$TIMES"); do
  RUN_ID="manual__cc_$(date -u +%Y%m%dT%H%M%SZ)_$i"
  echo "== Lần $i: trigger $RUN_ID"
  airflow dags trigger "$DAG" --run-id "$RUN_ID" >/dev/null
  for _ in $(seq 1 120); do
    STATE="$(airflow dags state "$DAG" "$RUN_ID" 2>/dev/null | tail -1 | tr -d '[:space:]')"
    case "$STATE" in success|failed) break ;; esac
    sleep 5
  done
  echo "   trạng thái DAG run: $STATE"
  airflow tasks states-for-dag-run "$DAG" "$RUN_ID" -o plain 2>/dev/null | awk '{print "   " $0}' || true
  SNAP="$OUT/$RUN_ID.json"
  python "$PROJECT_ROOT/scripts/check_exports.py" snapshot --run-id "$RUN_ID" --dag-state "$STATE" --out "$SNAP"
  snapshots+=("$SNAP")
  [ "$STATE" = success ] || { echo "[LỖI] DAG run $RUN_ID không thành công. Xem log task trên giao diện." >&2; exit 1; }
done

if [ "${#snapshots[@]}" -ge 2 ]; then
  python "$PROJECT_ROOT/scripts/check_exports.py" compare "${snapshots[@]}" --out "$OUT/rerun_compare.json"
fi

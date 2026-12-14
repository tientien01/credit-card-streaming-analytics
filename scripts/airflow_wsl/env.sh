# Biến môi trường dùng chung cho Airflow cài trong WSL. Dùng:  source scripts/airflow_wsl/env.sh
# Các script setup_airflow.sh / start_airflow.sh / trigger_dag.sh tự source file này.
#
# Ghi đè được trước khi source:
#   AIRFLOW_VENV   venv cài Airflow theo lab (mặc định ~/airflow_env)
#   AIRFLOW_HOME   thư mục Airflow (mặc định ~/airflow)
#   HDFS_USER      user Windows sở hữu thư mục HDFS (mặc định: tự lấy %USERNAME% của Windows)
#   WIN_HOST       địa chỉ máy Windows nhìn từ WSL (mặc định: tự dò 127.0.0.1 hoặc gateway WSL)

_cc_here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PROJECT_ROOT="$(cd "$_cc_here/../.." && pwd)"
export AIRFLOW_VENV="${AIRFLOW_VENV:-$HOME/airflow_env}"
export AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/airflow}"

if [ ! -x "$AIRFLOW_VENV/bin/airflow" ]; then
  echo "[LỖI] Không thấy Airflow trong $AIRFLOW_VENV. Cài Airflow theo hướng dẫn lab hoặc đặt AIRFLOW_VENV." >&2
  return 1 2>/dev/null || exit 1
fi
# shellcheck disable=SC1091
source "$AIRFLOW_VENV/bin/activate"

# Không hiện DAG mẫu của Airflow (không sửa airflow.cfg).
export AIRFLOW__CORE__LOAD_EXAMPLES=False

# User Windows sở hữu /credit_card_analytics trên HDFS (user WSL thường khác user Windows).
if [ -z "${HDFS_USER:-}" ]; then
  HDFS_USER="$(cmd.exe /c 'echo %USERNAME%' 2>/dev/null | tr -d '\r')"
  export HDFS_USER
fi

# HDFS chạy trên Windows. WSL mạng "mirrored" thấy nó ở 127.0.0.1; chế độ NAT thì qua gateway.
_cc_probe() { curl -s -m 3 -o /dev/null "http://$1:9870/webhdfs/v1/?op=GETFILESTATUS&user.name=${HDFS_USER}"; }
if [ -z "${WIN_HOST:-}" ]; then
  if _cc_probe 127.0.0.1; then
    WIN_HOST=127.0.0.1
  else
    _cc_gw="$(ip route show default 2>/dev/null | awk '{print $3; exit}')"
    if [ -n "$_cc_gw" ] && _cc_probe "$_cc_gw"; then WIN_HOST="$_cc_gw"; else WIN_HOST=127.0.0.1; fi
  fi
fi
export WIN_HOST
export STORAGE_BACKEND="${STORAGE_BACKEND:-hdfs}"
export WEBHDFS_URL="http://$WIN_HOST:9870/webhdfs/v1"
export WEBHDFS_DATANODE_HOST="$WIN_HOST"
export PYTHONIOENCODING=utf-8

echo "PROJECT_ROOT=$PROJECT_ROOT"
echo "AIRFLOW_HOME=$AIRFLOW_HOME  HDFS_USER=$HDFS_USER  WEBHDFS_URL=$WEBHDFS_URL  STORAGE_BACKEND=$STORAGE_BACKEND"
if ! _cc_probe "$WIN_HOST"; then
  echo "[CẢNH BÁO] Chưa gọi được WebHDFS ở $WIN_HOST:9870. Bật HDFS trên Windows: .\\scripts\\start_hdfs.ps1" >&2
fi
unset -f _cc_probe
unset _cc_here _cc_gw

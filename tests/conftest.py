import os
import socket
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# Chọn JVM cho Spark 3.5.9 bằng SPARK_JAVA_HOME nếu khác JAVA_HOME.
# Ghi đè PYSPARK_PYTHON toàn máy: worker và driver phải cùng một Python.
os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
# Dùng jar đi kèm PySpark cài bằng pip, tránh SPARK_HOME trỏ bản Spark khác phiên bản.
os.environ.pop("SPARK_HOME", None)
if os.environ.get("SPARK_JAVA_HOME"):
    os.environ["JAVA_HOME"] = os.environ["SPARK_JAVA_HOME"]


def port_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.5):
            return True
    except OSError:
        return False


def base_message(**over) -> dict:
    msg = {
        "schema_version": "1.0.0", "txn_id": "U0-C0-R000001", "source_row": 1,
        "user": "0", "card": "0", "year": "2002", "month": "9", "day": "1", "time": "06:21",
        "amount": "$134.09", "use_chip": "Swipe Transaction", "merchant_name": "3527213246127876953",
        "merchant_city": "La Verne", "merchant_state": "CA", "zip": "91750.0", "mcc": "5300",
        "errors": "", "is_fraud": "No", "produced_at": "2026-01-01T00:00:00.000+00:00",
    }
    msg.update(over)
    return msg


@pytest.fixture
def make_msg():
    return base_message

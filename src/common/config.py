"""Đọc cấu hình configs/pipeline.yaml và ghi đè bằng biến môi trường / file .env."""
from __future__ import annotations

import copy
import os
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parents[2]))
DEFAULT_CONFIG = PROJECT_ROOT / "configs" / "pipeline.yaml"

# biến môi trường -> (đường dẫn khóa trong YAML, kiểu)
ENV_OVERRIDES: dict[str, tuple[tuple[str, ...], type]] = {
    "CSV_PATH": (("dataset", "csv_path"), str),
    "KAFKA_BOOTSTRAP_SERVERS": (("kafka", "bootstrap_servers"), str),
    "KAFKA_TOPIC": (("kafka", "topic"), str),
    "HDFS_URI": (("storage", "hdfs_uri"), str),
    "WEBHDFS_URL": (("storage", "webhdfs_url"), str),
    "HDFS_ROOT": (("storage", "hdfs_root"), str),
    "HDFS_USER": (("storage", "hdfs_user"), str),
    "WEBHDFS_DATANODE_HOST": (("storage", "webhdfs_datanode_host"), str),
    "STORAGE_BACKEND": (("storage", "backend"), str),
    "LOCAL_LAKE_ROOT": (("storage", "local_root"), str),
    "EXPORT_DIR": (("exports", "local_dir"), str),
    "PRODUCER_MIN_INTERVAL": (("producer", "min_interval_sec"), float),
    "PRODUCER_MAX_INTERVAL": (("producer", "max_interval_sec"), float),
    "FX_STATIC_FALLBACK_RATE": (("fx", "static_fallback_rate"), float),
}


def _load_dotenv(path: Path) -> None:
    """Parser .env tối giản (KEY=VALUE); không ghi đè biến đã có trong môi trường."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def load_config(path: str | Path | None = None, use_env: bool = True) -> dict[str, Any]:
    cfg_path = Path(path) if path else DEFAULT_CONFIG
    with open(cfg_path, encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh) or {}
    cfg = copy.deepcopy(cfg)
    if use_env:
        _load_dotenv(PROJECT_ROOT / ".env")
        for env_key, (keys, typ) in ENV_OVERRIDES.items():
            raw = os.environ.get(env_key)
            if raw is None or raw == "":
                continue
            node = cfg
            for k in keys[:-1]:
                node = node.setdefault(k, {})
            node[keys[-1]] = typ(raw)
    return cfg


def resolve_path(p: str | Path) -> Path:
    """Đường dẫn tương đối được hiểu theo thư mục gốc repo."""
    p = Path(p)
    return p if p.is_absolute() else PROJECT_ROOT / p

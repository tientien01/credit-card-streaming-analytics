"""Tạo layout thư mục của dự án trên HDFS (qua WebHDFS) và kiểm tra ghi/đọc.

    python -m src.storage.hdfs_setup            # tạo thư mục + healthcheck
Chỉ tạo/ghi dưới storage.hdfs_root (mặc định /credit_card_analytics); không xóa dữ liệu nào.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone

from src.common.config import load_config
from src.storage.adapters import get_storage


def main(argv: list[str] | None = None) -> dict:
    cfg = load_config()
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    st = get_storage(cfg, "hdfs")
    created = []
    for rel in cfg["storage"]["layout"].values():
        st.mkdirs(rel)
        created.append(st.uri(rel))
    probe = "_healthcheck/probe.txt"
    payload = f"ok {datetime.now(timezone.utc).isoformat()}".encode()
    st.write_bytes(probe, payload)
    roundtrip = st.read_bytes(probe) == payload
    result = {"hdfs_root": st.uri(), "dirs": created, "write_read_roundtrip": roundtrip}
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if not roundtrip:
        raise SystemExit("HDFS healthcheck thất bại")
    return result


if __name__ == "__main__":
    main()

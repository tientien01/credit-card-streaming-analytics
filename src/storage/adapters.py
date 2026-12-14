"""Adapter lưu trữ: LocalStorage (thư mục local) và HdfsStorage (WebHDFS REST, không cần thư viện ngoài).

Cùng một layout thư mục (configs/pipeline.yaml -> storage.layout) cho cả hai backend:
    <root>/processed/valid/part-*.csv
    <root>/processed/fraud/part-*.csv
    <root>/processed/rejected/part-*.csv
    <root>/exports/*.csv
"""
from __future__ import annotations

import csv
import getpass
import io
import os
import posixpath
from pathlib import Path
from typing import Iterable
from urllib.parse import urlsplit, urlunsplit

import requests

from src.common.config import resolve_path


class StorageError(RuntimeError):
    pass


class LocalStorage:
    backend = "local"

    def __init__(self, root: str | Path):
        self.root = resolve_path(root)

    def _p(self, rel: str) -> Path:
        return self.root / rel

    def uri(self, rel: str = "") -> str:
        return str(self._p(rel))

    def mkdirs(self, rel: str) -> None:
        self._p(rel).mkdir(parents=True, exist_ok=True)

    def write_bytes(self, rel: str, data: bytes, overwrite: bool = True) -> None:
        p = self._p(rel)
        if p.exists() and not overwrite:
            raise StorageError(f"{p} đã tồn tại")
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(p.suffix + ".tmp")
        tmp.write_bytes(data)
        os.replace(tmp, p)  # ghi nguyên tử: reader không thấy file dở dang

    def read_bytes(self, rel: str) -> bytes:
        return self._p(rel).read_bytes()

    def exists(self, rel: str) -> bool:
        return self._p(rel).exists()

    def list_files(self, rel: str, suffix: str = "") -> list[str]:
        d = self._p(rel)
        if not d.exists():
            return []
        return sorted(f"{rel.rstrip('/')}/{f.name}" for f in d.iterdir()
                      if f.is_file() and f.name.endswith(suffix) and not f.name.startswith((".", "_")))


class HdfsStorage:
    """WebHDFS client tối giản. Chỉ thao tác dưới hdfs_root; không có hàm xóa thư mục."""

    backend = "hdfs"

    def __init__(self, webhdfs_url: str, root: str, user: str | None = None,
                 datanode_host: str | None = None, timeout: float = 60, session: requests.Session | None = None):
        self.base = webhdfs_url.rstrip("/")
        self.root = "/" + root.strip("/")
        self.user = user or os.environ.get("HDFS_USER") or getpass.getuser()
        self.datanode_host = datanode_host or os.environ.get("WEBHDFS_DATANODE_HOST")
        self.timeout = timeout
        self.s = session or requests.Session()

    def _abs(self, rel: str) -> str:
        return posixpath.join(self.root, rel.strip("/")) if rel else self.root

    def uri(self, rel: str = "") -> str:
        return self._abs(rel)

    def _url(self, rel: str, op: str, **params) -> tuple[str, dict]:
        q = {"op": op, "user.name": self.user, **{k: str(v).lower() if isinstance(v, bool) else v
                                                  for k, v in params.items()}}
        return f"{self.base}{self._abs(rel)}", q

    def _fix_redirect(self, location: str) -> str:
        if not self.datanode_host:
            return location
        parts = urlsplit(location)
        port = f":{parts.port}" if parts.port else ""
        return urlunsplit((parts.scheme, f"{self.datanode_host}{port}", parts.path, parts.query, parts.fragment))

    def _check(self, resp: requests.Response, what: str) -> requests.Response:
        if resp.status_code >= 400:
            raise StorageError(f"WebHDFS {what} lỗi {resp.status_code}: {resp.text[:300]}")
        return resp

    def mkdirs(self, rel: str) -> None:
        url, q = self._url(rel, "MKDIRS")
        self._check(self.s.put(url, params=q, timeout=self.timeout), f"MKDIRS {rel}")

    def write_bytes(self, rel: str, data: bytes, overwrite: bool = True) -> None:
        url, q = self._url(rel, "CREATE", overwrite=overwrite)
        r = self._check(self.s.put(url, params=q, allow_redirects=False, timeout=self.timeout), f"CREATE {rel}")
        loc = r.headers.get("Location")
        if not loc:
            raise StorageError("WebHDFS CREATE không trả về Location")
        self._check(self.s.put(self._fix_redirect(loc), data=data, timeout=self.timeout,
                               headers={"Content-Type": "application/octet-stream"}), f"WRITE {rel}")

    def read_bytes(self, rel: str) -> bytes:
        url, q = self._url(rel, "OPEN")
        r = self._check(self.s.get(url, params=q, allow_redirects=False, timeout=self.timeout), f"OPEN {rel}")
        if r.status_code in (301, 302, 307) and r.headers.get("Location"):
            r = self._check(self.s.get(self._fix_redirect(r.headers["Location"]), timeout=self.timeout),
                            f"READ {rel}")
        return r.content

    def exists(self, rel: str) -> bool:
        url, q = self._url(rel, "GETFILESTATUS")
        return self.s.get(url, params=q, timeout=self.timeout).status_code == 200

    def list_files(self, rel: str, suffix: str = "") -> list[str]:
        url, q = self._url(rel, "LISTSTATUS")
        r = self.s.get(url, params=q, timeout=self.timeout)
        if r.status_code == 404:
            return []
        self._check(r, f"LISTSTATUS {rel}")
        out = []
        for st in r.json()["FileStatuses"]["FileStatus"]:
            name = st["pathSuffix"]
            if st["type"] == "FILE" and name.endswith(suffix) and not name.startswith((".", "_")):
                out.append(f"{rel.rstrip('/')}/{name}")
        return sorted(out)


def get_storage(cfg: dict, backend: str | None = None):
    s = cfg["storage"]
    backend = backend or s.get("backend", "local")
    if backend == "local":
        return LocalStorage(s["local_root"])
    if backend == "hdfs":
        return HdfsStorage(s["webhdfs_url"], s["hdfs_root"], s.get("hdfs_user"), s.get("webhdfs_datanode_host"))
    raise ValueError(f"backend không hỗ trợ: {backend}")


def records_to_csv_bytes(records: Iterable[dict], columns: list[str], encoding: str = "utf-8") -> bytes:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=columns, extrasaction="ignore", lineterminator="\n")
    w.writeheader()
    for r in records:
        # boolean ghi "true"/"false" giống Spark CSV để hai đường xử lý cho cùng định dạng
        w.writerow({k: (str(v).lower() if isinstance(v, bool) else v) for k, v in r.items()})
    return buf.getvalue().encode(encoding)

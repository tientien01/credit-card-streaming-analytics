"""Lấy tỷ giá USD→VND: API chính, Web Scraping dự phòng, tỷ giá tĩnh là phương án cuối (luôn gắn nhãn nguồn).

Nguồn:
- API: https://open.er-api.com/v6/latest/USD (ExchangeRate-API, gói miễn phí, không cần key).
- Scraping: trang XML tỷ giá công khai của Vietcombank, đọc thuộc tính cột cấu hình (mặc định "Transfer").
"""
from __future__ import annotations

import logging
import threading
import time
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Callable

import requests

log = logging.getLogger("fx")


@dataclass(frozen=True)
class FxQuote:
    rate: float
    source: str          # api | scrape | static_fallback | manual
    fetched_at: str      # ISO-8601 UTC
    detail: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def fetch_from_api(url: str, target: str = "VND", timeout: float = 10,
                   get: Callable = requests.get) -> FxQuote:
    resp = get(url, timeout=timeout)
    resp.raise_for_status()
    data = resp.json()
    if data.get("result") not in (None, "success"):
        raise ValueError(f"API trả về result={data.get('result')}")
    rate = float(data["rates"][target])
    if rate <= 0:
        raise ValueError("Tỷ giá API không hợp lệ")
    return FxQuote(rate, "api", _now(), f"{url} (time_last_update_utc={data.get('time_last_update_utc')})")


def parse_vietcombank_xml(xml_text: str, currency: str = "USD", column: str = "Transfer") -> float:
    root = ET.fromstring(xml_text)
    for node in root.iter("Exrate"):
        if node.get("CurrencyCode", "").strip().upper() == currency.upper():
            raw = (node.get(column) or "").strip().replace(",", "")
            if not raw or raw == "-":
                raise ValueError(f"Cột {column} trống cho {currency}")
            return float(raw)
    raise ValueError(f"Không tìm thấy {currency} trong XML")


def fetch_from_scrape(url: str, currency: str = "USD", column: str = "Transfer", timeout: float = 10,
                      get: Callable = requests.get) -> FxQuote:
    resp = get(url, timeout=timeout, headers={"User-Agent": "cc-streaming-analytics/1.0"})
    resp.raise_for_status()
    rate = parse_vietcombank_xml(resp.text, currency, column)
    return FxQuote(rate, "scrape", _now(), f"{url} column={column}")


class FxRateProvider:
    """Cache tỷ giá theo TTL; thử API -> scraping -> tỷ giá tĩnh. Thread-safe cho foreachBatch."""

    def __init__(self, cfg: dict, get: Callable = requests.get, clock: Callable[[], float] = time.monotonic):
        self.cfg = cfg
        self._get = get
        self._clock = clock
        self._lock = threading.Lock()
        self._quote: FxQuote | None = None
        self._ts = 0.0
        self.attempt_log: list[dict] = []

    def _fetch(self) -> FxQuote:
        c = self.cfg
        timeout = c.get("timeout_sec", 10)
        try:
            return fetch_from_api(c["api_url"], c.get("target_currency", "VND"), timeout, self._get)
        except Exception as exc:  # noqa: BLE001 - mọi lỗi API đều chuyển sang phương án dự phòng
            log.warning("FX API lỗi (%s) -> chuyển sang Web Scraping", exc)
            self.attempt_log.append({"source": "api", "error": str(exc)})
        try:
            return fetch_from_scrape(c["scrape_url"], c.get("base_currency", "USD"),
                                     c.get("scrape_rate_column", "Transfer"), timeout, self._get)
        except Exception as exc:  # noqa: BLE001
            log.warning("FX scraping lỗi (%s) -> dùng tỷ giá tĩnh", exc)
            self.attempt_log.append({"source": "scrape", "error": str(exc)})
        return FxQuote(float(c["static_fallback_rate"]), "static_fallback", _now(),
                       "configs/pipeline.yaml fx.static_fallback_rate")

    def get_quote(self, force: bool = False) -> FxQuote:
        with self._lock:
            ttl = self.cfg.get("cache_ttl_sec", 3600)
            if force or self._quote is None or self._clock() - self._ts > ttl:
                self._quote = self._fetch()
                self._ts = self._clock()
                log.info("Tỷ giá USD->VND = %s (nguồn %s)", self._quote.rate, self._quote.source)
            return self._quote

import pytest
import requests

from src.processing.fx import FxRateProvider, parse_vietcombank_xml

VCB_XML = """<ExrateList><DateTime>11/27/2026</DateTime>
<Exrate CurrencyCode="EUR" CurrencyName="EURO" Buy="1" Transfer="2" Sell="3" />
<Exrate CurrencyCode="USD" CurrencyName="US DOLLAR" Buy="25,620.00" Transfer="25,650.00" Sell="26,030.00" />
</ExrateList>"""

CFG = {"api_url": "https://api.test/USD", "scrape_url": "https://vcb.test/xml", "target_currency": "VND",
       "base_currency": "USD", "scrape_rate_column": "Transfer", "timeout_sec": 1, "cache_ttl_sec": 100,
       "static_fallback_rate": 26000}


class Resp:
    def __init__(self, json_data=None, text="", status=200):
        self._j, self.text, self.status_code = json_data, text, status

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))

    def json(self):
        return self._j


def make_get(api_ok=True, scrape_ok=True, calls=None):
    def get(url, **kw):
        if calls is not None:
            calls.append(url)
        if "api" in url:
            if not api_ok:
                raise requests.ConnectionError("down")
            return Resp({"result": "success", "rates": {"VND": 25812.6}})
        if not scrape_ok:
            return Resp(status=503)
        return Resp(text=VCB_XML)
    return get


def test_parse_vcb():
    assert parse_vietcombank_xml(VCB_XML) == 25650.0
    assert parse_vietcombank_xml(VCB_XML, column="Sell") == 26030.0
    with pytest.raises(ValueError):
        parse_vietcombank_xml(VCB_XML, currency="JPY")


def test_api_first():
    q = FxRateProvider(CFG, get=make_get()).get_quote()
    assert q.source == "api" and q.rate == 25812.6


def test_fallback_to_scrape():
    p = FxRateProvider(CFG, get=make_get(api_ok=False))
    q = p.get_quote()
    assert q.source == "scrape" and q.rate == 25650.0 and p.attempt_log[0]["source"] == "api"


def test_fallback_to_static():
    q = FxRateProvider(CFG, get=make_get(api_ok=False, scrape_ok=False)).get_quote()
    assert q.source == "static_fallback" and q.rate == 26000


def test_cache_ttl():
    calls, now = [], [0.0]
    p = FxRateProvider(CFG, get=make_get(calls=calls), clock=lambda: now[0])
    p.get_quote(); p.get_quote()
    assert len(calls) == 1
    now[0] = 101
    p.get_quote()
    assert len(calls) == 2

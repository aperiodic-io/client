"""The client asks for compacted months as one file (``monthly_files=true``).

The API serves a compacted month in place of its days only to clients that
ask, because older clients and the CLI save files by period and would keep a
month next to the days of that month saved earlier. This client reads metrics
into memory and keeps raw files on disk once per row whatever was saved
before, so it can take the month: one download instead of ~30.
"""

from __future__ import annotations

from datetime import date

import httpx
import respx

from aperiodic.endpoints.raw import _RawRequest
from aperiodic.endpoints.utils import _fetch_presigned_urls

BASE = "https://api.example.com/api/v1"


@respx.mock
async def test_metric_listing_asks_for_monthly_files():
    route = respx.get(f"{BASE}/data/trade-metrics").mock(
        return_value=httpx.Response(200, json={"files": []})
    )

    await _fetch_presigned_urls(
        api_key="key-1",
        bucket="trade-metrics",
        timestamp="exchange",
        interval="1h",
        exchange="binance-futures",
        symbol="perpetual-BTC-USDT:USDT",
        start_date=date(2026, 9, 1),
        end_date=date(2026, 9, 30),
        base_url=BASE,
    )

    assert route.calls.last.request.url.params["monthly_files"] == "true"


@respx.mock
async def test_raw_listing_asks_for_monthly_files():
    route = respx.get(f"{BASE}/data/raw/trades").mock(
        return_value=httpx.Response(200, json={"files": [], "missing_periods": []})
    )

    await _RawRequest(
        api_key="key-1",
        dataset="trades",
        exchange="binance-futures",
        symbol="perpetual-BTC-USDT:USDT",
        base_url=BASE,
        preview=False,
    ).files(date(2026, 9, 1), date(2026, 9, 30))

    assert route.calls.last.request.url.params["monthly_files"] == "true"

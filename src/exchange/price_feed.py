"""
실시간 시세 피드 유틸 — BTC 트렌드 감시 및 티커 캐시.
"""

from __future__ import annotations

import time
from collections import deque

from config.trading_params import get_param
from src.core.event_bus import TickerEvent

BTC_MARKET = "KRW-BTC"


class BtcTrendMonitor:
    """KRW-BTC 최근 N초 가격 흐름 — Panic Sell Guard SSOT."""

    def __init__(self) -> None:
        self._samples: deque[tuple[int, float]] = deque(maxlen=240)

    def record(self, ts_ms: int, price: float) -> None:
        if price <= 0:
            return
        ts = ts_ms if ts_ms > 0 else int(time.time() * 1000)
        self._samples.append((ts, price))

    def change_pct(self, window_sec: int | None = None) -> float | None:
        if not self._samples:
            return None
        window_ms = int(
            (window_sec if window_sec is not None else float(get_param("btc_panic_window_sec", 180)))
            * 1000
        )
        now_ts, now_px = self._samples[-1]
        cutoff = now_ts - window_ms
        base_px: float | None = None
        for ts, px in self._samples:
            if ts <= cutoff:
                base_px = px
            else:
                break
        if base_px is None:
            base_px = self._samples[0][1]
        if base_px <= 0:
            return None
        return (now_px - base_px) / base_px

    def is_panic(self) -> bool:
        chg = self.change_pct()
        if chg is None:
            return False
        threshold = -float(get_param("btc_panic_drop_pct", 0.005))
        return chg <= threshold


class MarketTickerCache:
    """종목별 당일 등락률 캐시 (TickerEvent 기반)."""

    def __init__(self) -> None:
        self._signed_change_rate: dict[str, float] = {}

    def update(self, event: TickerEvent) -> None:
        if event.signed_change_rate != 0.0:
            self._signed_change_rate[event.market] = event.signed_change_rate
        elif event.opening_price > 0 and event.trade_price > 0:
            self._signed_change_rate[event.market] = (
                event.trade_price - event.opening_price
            ) / event.opening_price

    def get_daily_change(self, market: str) -> float:
        return self._signed_change_rate.get(market, 0.0)

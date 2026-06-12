"""
매수 체결(BID) rolling 유입량 vs 매도 호가 잔량 Orderbook Flow 추적.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque

from config.trading_params import get_param
from src.core.event_bus import OrderbookSnapshot, TradeEvent

logger = logging.getLogger(__name__)


class OrderbookFlowTracker:
    """종목별 최근 매수 체결대금(KRW) rolling 윈도우."""

    def __init__(self) -> None:
        self._windows: dict[str, deque[tuple[int, float]]] = {}
        self._sums: dict[str, float] = {}

    def _window_ms(self) -> int:
        sec = float(get_param("strat_breakout_flow_window_sec", 5.0))
        return int(sec * 1000)

    def _ensure(self, market: str) -> deque[tuple[int, float]]:
        if market not in self._windows:
            self._windows[market] = deque(maxlen=500)
            self._sums[market] = 0.0
        return self._windows[market]

    def _prune(self, market: str, now_ms: int) -> None:
        window = self._windows.get(market)
        if window is None:
            return
        cutoff = now_ms - self._window_ms()
        while window and window[0][0] < cutoff:
            _, dropped = window.popleft()
            self._sums[market] -= dropped

    async def on_trade(self, event: TradeEvent) -> None:
        if event.ask_bid.upper() != "BID":
            return
        if event.trade_price <= 0 or event.trade_volume <= 0:
            return

        market = event.market
        ts = event.trade_timestamp_ms or int(time.time() * 1000)
        notional = event.trade_price * event.trade_volume

        window = self._ensure(market)
        window.append((ts, notional))
        self._sums[market] = self._sums.get(market, 0.0) + notional
        self._prune(market, ts)

    def get_buy_flow_krw(self, market: str) -> float:
        now_ms = int(time.time() * 1000)
        self._prune(market, now_ms)
        return self._sums.get(market, 0.0)

    async def run_trade_consumer(self, queue: asyncio.Queue) -> None:
        while True:
            event = await queue.get()
            try:
                if isinstance(event, TradeEvent):
                    await self.on_trade(event)
            except Exception:
                logger.exception("OrderbookFlowTracker trade 처리 예외")
            finally:
                queue.task_done()


def passes_orderbook_flow(
    buy_flow_krw: float,
    snap: OrderbookSnapshot,
    *,
    min_ratio: float,
) -> tuple[bool, float]:
    """매수 유입 / 매도 호가 잔량(KRW) 비율 검사."""
    if snap.best_ask_price <= 0:
        return False, 0.0
    ask_depth_krw = snap.total_ask_size * snap.best_ask_price
    if ask_depth_krw <= 0:
        return False, 0.0
    ratio = buy_flow_krw / ask_depth_krw
    return ratio >= min_ratio, ratio

"""
REST 배치 ticker 기반 전 종목 거래량 돌파 스캐너.

WebSocket trade 262종 구독 없이 acc_trade_price 델타로 버스트를 감지합니다.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import urllib.error
import urllib.request
from collections import deque
from dataclasses import dataclass, field
from typing import Awaitable, Callable

from config.trading_params import get_param

logger = logging.getLogger(__name__)

BATCH_SIZE = 100
_UPBIT_TICKER_URL = "https://api.upbit.com/v1/ticker"


@dataclass(slots=True)
class ScannerWindow:
    """종목별 최근 체결대금(REST 델타) 윈도우."""

    records: deque[tuple[int, float]]
    rolling_sum: float = 0.0


def _fetch_ticker_batch_sync(markets: list[str]) -> list[dict]:
    """Upbit REST ticker 배치 조회 (동기, to_thread용)."""
    if not markets:
        return []
    markets_param = ",".join(markets)
    url = f"{_UPBIT_TICKER_URL}?markets={markets_param}"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            data = json.loads(resp.read().decode())
        return data if isinstance(data, list) else []
    except (urllib.error.URLError, json.JSONDecodeError, OSError) as exc:
        logger.warning("REST ticker 배치 실패 (%d종): %s", len(markets), exc)
        return []


class VolumeScanner:
    """
    전 종목 REST 폴링 스캐너.

    on_burst(market) 콜백이 True를 반환하면 호출측에서 active_targets 등록을 진행합니다.
    """

    def __init__(
        self,
        all_markets: list[str],
        baseline_notional: dict[str, float],
        on_burst: Callable[[str], Awaitable[None]],
        shutdown_event: asyncio.Event,
        slots_full_provider: Callable[[], bool] | None = None,
        tier_is_small_cap: Callable[[str], bool] | None = None,
    ) -> None:
        self._all_markets = list(all_markets)
        self._baseline = baseline_notional
        self._on_burst = on_burst
        self._shutdown = shutdown_event
        self._slots_full_provider = slots_full_provider
        self._tier_is_small_cap = tier_is_small_cap
        self._state: dict[str, ScannerWindow] = {
            m: ScannerWindow(records=deque(maxlen=300)) for m in self._all_markets
        }
        self._last_acc_price: dict[str, float] = {}

    async def _fetch_all_tickers(self) -> list[dict]:
        """전 종목 ticker를 100종 단위 배치로 조회."""
        results: list[dict] = []
        for i in range(0, len(self._all_markets), BATCH_SIZE):
            batch = self._all_markets[i : i + BATCH_SIZE]
            chunk = await asyncio.to_thread(_fetch_ticker_batch_sync, batch)
            results.extend(chunk)
        return results

    def _process_ticker_row(self, row: dict, now_ms: int) -> bool:
        """단일 ticker 행 처리 — 버스트 시 True."""
        market = str(row.get("market", ""))
        if not market or market not in self._state:
            return False

        acc_price = float(row.get("acc_trade_price_24h", 0) or 0)
        prev_acc = self._last_acc_price.get(market)
        self._last_acc_price[market] = acc_price

        if prev_acc is None:
            return False

        notional_delta = max(acc_price - prev_acc, 0.0)
        if notional_delta <= 0:
            return False

        window = self._state[market]
        window.records.append((now_ms, notional_delta))
        window.rolling_sum += notional_delta

        window_ms = int(float(get_param("scanner_window_sec", 5.0)) * 1000)
        burst_multiplier = float(get_param("scanner_burst_multiplier", 5.0))
        if self._tier_is_small_cap is not None and self._tier_is_small_cap(market):
            abs_notional = float(
                get_param("scanner_spike_abs_notional_krw", 80_000_000.0)
            )
        else:
            abs_notional = float(
                get_param("scanner_abs_notional_krw", 200_000_000.0)
            )

        while window.records and now_ms - window.records[0][0] > window_ms:
            _, dropped = window.records.popleft()
            window.rolling_sum -= dropped

        baseline = self._baseline.get(market, 1_000_000.0)
        return (
            window.rolling_sum >= baseline * burst_multiplier
            or window.rolling_sum >= abs_notional
        )

    def get_rolling_notional(self, market: str) -> float:
        window = self._state.get(market)
        if window is None:
            return 0.0
        return window.rolling_sum

    async def _poll_once(self) -> None:
        rows = await self._fetch_all_tickers()
        now_ms = int(time.time() * 1000)
        for row in rows:
            try:
                if self._process_ticker_row(row, now_ms):
                    await self._on_burst(str(row.get("market", "")))
            except Exception:
                logger.exception("volume_scanner 행 처리 예외")

    async def run_poll_loop(self) -> None:
        """REST 폴링 루프 — shutdown_event까지. 슬롯 만석 시 폴링 스킵."""
        while not self._shutdown.is_set():
            interval = float(get_param("scanner_rest_poll_interval_sec", 2.0))
            try:
                if self._slots_full_provider and self._slots_full_provider():
                    logger.debug("스캐너 스킵 — 슬롯 만석")
                else:
                    await self._poll_once()
            except Exception:
                logger.exception("volume_scanner poll 예외")
            try:
                await asyncio.wait_for(self._shutdown.wait(), timeout=interval)
                break
            except asyncio.TimeoutError:
                pass

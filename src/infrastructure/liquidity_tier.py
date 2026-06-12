"""
Upbit 24h 거래대금(acc_trade_price_24h) 기반 유동성 티어 분류.

외부 시총 API 없이 거래대금 proxy로 대형/중형+(상위 30%) vs 소형(하위 70%)을 구분합니다.
"""

from __future__ import annotations

import logging
import math

from config.trading_params import get_param

logger = logging.getLogger(__name__)

FIXED_LARGE_CAPS = frozenset({
    "KRW-BTC",
    "KRW-ETH",
    "KRW-SOL",
    "KRW-XRP",
    "KRW-DOGE",
})


class LiquidityTierRegistry:
    """24h 거래대금 proxy 기반 종목 티어 레지스트리."""

    def __init__(self) -> None:
        self._acc_24h: dict[str, float] = {}
        self._cutoff: float = 0.0

    def update_from_ticker_rows(self, rows: list[dict]) -> None:
        """REST ticker 배치 결과로 acc_24h·상위 30% 컷오프를 갱신합니다."""
        acc: dict[str, float] = {}
        for row in rows:
            market = str(row.get("market", ""))
            if not market:
                continue
            acc[market] = float(row.get("acc_trade_price_24h", 0) or 0)

        if not acc:
            return

        self._acc_24h = acc
        values = sorted(acc.values(), reverse=True)
        n = len(values)
        top_pct = float(get_param("liquidity_tier_top_pct", 0.30))
        idx = min(max(math.floor(n * top_pct), 0), n - 1)
        self._cutoff = values[idx]

        large_med_count = sum(
            1 for m, v in acc.items()
            if m in FIXED_LARGE_CAPS or v >= self._cutoff
        )
        logger.info(
            "유동성 티어 갱신: 종목=%d cutoff=%.0f KRW 대형/중형+=%d",
            n,
            self._cutoff,
            large_med_count,
        )

    def acc_trade_24h(self, market: str) -> float:
        return self._acc_24h.get(market, 0.0)

    def is_large_or_medium(self, market: str) -> bool:
        """고정 대형주 5종 또는 24h 거래대금 상위 30% 구간."""
        if market in FIXED_LARGE_CAPS:
            return True
        acc = self._acc_24h.get(market)
        if acc is None:
            return market in FIXED_LARGE_CAPS
        return acc >= self._cutoff

    def is_small_cap(self, market: str) -> bool:
        """고정 대형주 제외, 24h 거래대금 하위 70%."""
        return not self.is_large_or_medium(market)

    def effective_min_notional(self, market: str, floor: float) -> float:
        """24h 거래대금 × proxy_pct 와 floor 중 큰 값."""
        acc = self._acc_24h.get(market, 0.0)
        if acc <= 0:
            return floor
        pct = float(get_param("liquidity_mcap_proxy_pct", 0.0001))
        return max(floor, acc * pct)

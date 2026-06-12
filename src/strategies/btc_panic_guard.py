"""BTC Panic Sell Guard — 알트코인 진입 공통 차단 레이어."""

from __future__ import annotations

import logging

from config.environment import symbol_from_ticker
from src.exchange.price_feed import BTC_MARKET, BtcTrendMonitor

logger = logging.getLogger(__name__)


def check_btc_panic_guard(market: str, btc_monitor: BtcTrendMonitor) -> bool:
    """True = 진입 허용, False = BTC 급락으로 차단."""
    if market == BTC_MARKET:
        return True
    if btc_monitor.is_panic():
        logger.info(
            "🛑 [BTC 가드 발동] 비트코인 급락 감지로 인해 알트코인 매수 진입을 안전하게 차단합니다. (%s)",
            symbol_from_ticker(market),
        )
        return False
    return True

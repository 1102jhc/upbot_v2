"""
aiohttp 기반 1분 단위 배치성 매매 요약 텔레그램 알림 봇.

매 틱마다 알림하지 않고 60초마다 체결·PnL·latency 요약을 전송합니다.
"""

from __future__ import annotations

import asyncio
import logging
import time

import aiohttp

from config.environment import TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
from src.core.clock import LatencyKind, LatencyTracker
from src.risk.position import PositionTracker

logger = logging.getLogger(__name__)


class ThrottledNotifier:
    """
    1분 배치 텔레그램 알림.

    trade_count, pnl, avg latency를 누적 후 flush.
    """

    def __init__(
        self,
        position: PositionTracker,
        latency: LatencyTracker,
        price_feed: dict[str, float],
        interval_sec: float = 60.0,
    ) -> None:
        self._position = position
        self._latency = latency
        self._prices = price_feed
        self._interval = interval_sec
        self._trade_count = 0
        self._last_flush = time.monotonic()

    def record_trade(self) -> None:
        """체결 1건 카운트."""
        self._trade_count += 1

    async def _send_telegram(self, text: str) -> None:
        if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
            return
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        payload = {"chat_id": TELEGRAM_CHAT_ID, "text": text}
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, json=payload, timeout=10) as resp:
                    if resp.status != 200:
                        logger.warning("Telegram 전송 실패: %d", resp.status)
        except Exception as exc:
            logger.warning("Telegram 예외: %s", exc)

    async def send_immediate(self, text: str) -> None:
        """배치 요약과 분리된 즉시 텔레그램 전송."""
        await self._send_telegram(text)

    async def send_trade_fill(self, mode: str, market: str, side: str) -> None:
        """종목별 체결 알림 즉시 전송."""
        action = "매수 완료" if side.upper() == "BID" else "매도 완료"
        symbol = market.replace("KRW-", "")
        await self.send_immediate(f"[{mode}] {symbol} {action}")

    async def flush(self) -> None:
        """누적 요약 전송."""
        krw = await self._position.get_krw()
        pnl = await self._position.daily_pnl_pct(self._prices)
        ingress = self._latency.avg_latency_ms(LatencyKind.INGRESS)
        processing = self._latency.avg_latency_ms(LatencyKind.PROCESSING)
        egress = self._latency.avg_latency_ms(LatencyKind.EGRESS)

        text = (
            f"[upbot_hft] 1분 요약\n"
            f"체결: {self._trade_count}건\n"
            f"KRW: {krw:,.0f}\n"
            f"당일PnL: {pnl:.2%}\n"
            f"Latency(ms) I/P/E: {ingress:.1f}/{processing:.1f}/{egress:.1f}"
        )
        await self._send_telegram(text)
        self._trade_count = 0
        self._last_flush = time.monotonic()

    async def run_loop(self) -> None:
        """백그라운드 flush 루프."""
        while True:
            await asyncio.sleep(self._interval)
            try:
                await self.flush()
            except Exception:
                logger.exception("ThrottledNotifier flush 예외")

"""
aiohttp 기반 텔레그램 알림.

- 매수/매도: 체결 즉시
- 포트폴리오 요약: telegram_portfolio_interval_sec(기본 5분)마다
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime

import aiohttp

from config.environment import TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
from config.trading_params import get_param
from src.core.clock import LatencyTracker
from src.risk.position import PositionTracker

logger = logging.getLogger(__name__)

CALC_ERROR_PNL = "[CALC_ERROR]"


def _normalize_prices(price_feed: dict[str, float]) -> dict[str, float]:
    """price_feed(KRW-XXX) → symbol(BTC) 키 정규화."""
    out: dict[str, float] = {}
    for market, px in price_feed.items():
        if px <= 0:
            continue
        sym = market.replace("KRW-", "").upper()
        if sym:
            out[sym] = px
    return out


def _short_strategy(strategy_id: str) -> str:
    sid = (strategy_id or "").strip()
    if sid.startswith("STRAT_"):
        return sid[6:]
    return sid or "—"


class ThrottledNotifier:
    """체결 즉시 알림 + 주기적 포트폴리오 요약."""

    def __init__(
        self,
        position: PositionTracker,
        latency: LatencyTracker,
        price_feed: dict[str, float],
        interval_sec: float | None = None,
    ) -> None:
        self._position = position
        self._latency = latency  # main_hft DI 호환
        self._prices = price_feed
        self._interval = interval_sec or float(
            get_param("telegram_portfolio_interval_sec", 300.0)
        )
        self._daily_trade_count = 0
        self._last_flush = time.monotonic()

    def record_trade(self) -> None:
        """당일 체결 1건 카운트 (BID/ASK 모두)."""
        self._daily_trade_count += 1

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
        """포트폴리오/체결과 분리된 즉시 텔레그램 전송."""
        await self._send_telegram(text)

    async def send_trade_fill(
        self,
        mode: str,
        market: str,
        side: str,
        fill_price: float = 0.0,
        fill_volume: float = 0.0,
        avg_buy_price: float = 0.0,
        strategy_id: str = "",
    ) -> None:
        """종목별 체결 알림 즉시 전송."""
        symbol = market.replace("KRW-", "")
        current_krw = await self._position.get_krw()
        total_krw = fill_price * fill_volume
        strat = _short_strategy(strategy_id)

        if side.upper() == "BID":
            text = (
                f"🟢 매수 | {symbol} ({strat})\n"
                f"체결 {fill_price:,.0f}원 · {fill_volume:.8f} {symbol}\n"
                f"금액 {total_krw:,.0f}원 · 예수금 {current_krw:,.0f}원"
            )
        elif avg_buy_price > 0 and fill_price > 0:
            fee = float(get_param("fee_rate", 0.0005))
            buy_cost = avg_buy_price * fill_volume
            sell_net = fill_price * fill_volume * (1 - fee)
            pnl_krw = sell_net - buy_cost
            pnl_pct = (pnl_krw / buy_cost) * 100 if buy_cost > 0 else 0.0
            text = (
                f"🔴 매도 | {symbol} ({strat})\n"
                f"{avg_buy_price:,.0f} → {fill_price:,.0f} · "
                f"{pnl_pct:+.2f}% ({pnl_krw:+,.0f}원)\n"
                f"예수금 {current_krw:,.0f}원"
            )
        else:
            text = (
                f"🔴 매도 | {symbol} ({strat})\n"
                f"체결 {fill_price:,.0f}원 · {total_krw:,.0f}원\n"
                f"예수금 {current_krw:,.0f}원"
            )
        await self.send_immediate(text)

    async def _format_portfolio_snapshot(self) -> str:
        prices = _normalize_prices(self._prices)
        krw = await self._position.get_krw()
        daily_pnl = await self._position.daily_pnl_pct(prices)
        equity = await self._position.total_equity_krw(prices)
        positions = await self._position.get_all_positions()
        now_label = datetime.now().strftime("%H:%M")

        lines = [
            f"📊 포트폴리오 ({now_label})",
            "",
            f"당일 PnL: {daily_pnl:+.2%}",
            f"당일 체결: {self._daily_trade_count}건",
            f"예수금: {krw:,.0f}원",
        ]

        open_positions = [
            (sym, pos)
            for sym, pos in positions.items()
            if pos.volume > 0
        ]

        if open_positions:
            lines.append("")
            lines.append(f"보유 {len(open_positions)}종목")
            for sym, pos in sorted(open_positions):
                mark = prices.get(sym.upper(), 0.0)
                notional = pos.volume * (mark if mark > 0 else pos.avg_price)
                if mark > 0 and pos.avg_price > 0:
                    pnl_pct = (mark / pos.avg_price - 1.0) * 100.0
                    lines.append(
                        f"· {sym}  {pnl_pct:+.2f}%  ({notional:,.0f}원)"
                    )
                else:
                    lines.append(
                        f"· {sym}  {CALC_ERROR_PNL}  ({notional:,.0f}원)"
                    )
        else:
            lines.append("")
            lines.append("보유 0종목")

        lines.append("")
        lines.append(f"합계 평가: {equity:,.0f}원")
        return "\n".join(lines)

    async def flush(self) -> None:
        """포트폴리오 요약 전송."""
        text = await self._format_portfolio_snapshot()
        await self._send_telegram(text)
        self._last_flush = time.monotonic()

    async def run_loop(self) -> None:
        """백그라운드 포트폴리오 요약 루프."""
        while True:
            interval = float(get_param("telegram_portfolio_interval_sec", 300.0))
            self._interval = interval
            await asyncio.sleep(interval)
            try:
                await self.flush()
            except Exception:
                logger.exception("ThrottledNotifier flush 예외")

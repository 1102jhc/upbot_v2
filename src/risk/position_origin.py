"""
원자성이 보장되며 실전 서버와 실시간 동기화되는 잔고 및 평단가 트래커 (SSOT).

잔고·보유 수량·평단가는 이 모듈에서만 수정하며,
매 1분 REST reconcile로 업비트 서버와 강제 보정합니다.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass

import pyupbit

from config.environment import (
    MOCK_INITIAL_KRW,
    TRADING_MODE,
    TradingMode,
    UPBIT_ACCESS_KEY,
    UPBIT_SECRET_KEY,
    symbol_from_ticker,
)
from config.trading_params import get_param
from src.core.clock import TimedLock, LockTimeoutError

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class Position:
    """단일 코인 포지션 스냅샷."""

    symbol: str
    volume: float
    avg_price: float


class PositionTracker:
    """
    Single Source of Truth — KRW 잔고 및 코인 포지션 관리.

    모든 mutate는 TimedLock(200ms)으로 보호됩니다.
    """

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._krw: float = MOCK_INITIAL_KRW if TRADING_MODE == TradingMode.MOCK else 0.0
        # symbol -> (volume, avg_price)
        self._positions: dict[str, tuple[float, float]] = {}
        self._day_start_equity: float = self._krw
        self._initialized = False

    async def initialize(self) -> None:
        """시작 시 REST 잔고 조회로 초기화 (DRY_RUN / LIVE)."""
        if TRADING_MODE == TradingMode.MOCK:
            self._day_start_equity = self._krw
            self._initialized = True
            return

        await self.reconcile(force=True)
        self._day_start_equity = await self.total_equity_krw()
        self._initialized = True

    def _timeout(self) -> float:
        return float(get_param("lock_timeout_sec", 0.2))

    async def get_krw(self) -> float:
        """원화 잔고 조회."""
        async with TimedLock(self._lock, self._timeout()):
            return self._krw

    async def get_position(self, symbol: str) -> Position:
        """코인 포지션 조회."""
        symbol = symbol.upper()
        async with TimedLock(self._lock, self._timeout()):
            vol, avg = self._positions.get(symbol, (0.0, 0.0))
            return Position(symbol=symbol, volume=vol, avg_price=avg)

    async def get_all_positions(self) -> dict[str, Position]:
        """전체 포지션 스냅샷."""
        async with TimedLock(self._lock, self._timeout()):
            return {
                sym: Position(symbol=sym, volume=v, avg_price=a)
                for sym, (v, a) in self._positions.items()
                if v > 0
            }

    async def apply_fill(
        self,
        symbol: str,
        side: str,
        price: float,
        volume: float,
        fee_rate: float | None = None,
    ) -> None:
        """
        체결 결과를 SSOT에 반영합니다.

        Args:
            symbol: BTC
            side: BID(매수) / ASK(매도)
            price: 체결가
            volume: 체결량
            fee_rate: 수수료율 (기본 trading_params)
        """
        fee = fee_rate if fee_rate is not None else float(get_param("fee_rate", 0.0005))
        symbol = symbol.upper()
        side = side.upper()

        async with TimedLock(self._lock, self._timeout()):
            if side == "BID":
                cost = price * volume
                if cost > self._krw:
                    raise ValueError(f"KRW 잔고 부족: 필요 {cost}, 보유 {self._krw}")

                self._krw -= cost
                net_volume = volume * (1.0 - fee)
                prev_vol, prev_avg = self._positions.get(symbol, (0.0, 0.0))
                new_vol = prev_vol + net_volume
                if new_vol > 0:
                    new_avg = (prev_avg * prev_vol + price * net_volume) / new_vol
                else:
                    new_avg = price
                self._positions[symbol] = (new_vol, new_avg)

            elif side == "ASK":
                prev_vol, prev_avg = self._positions.get(symbol, (0.0, 0.0))
                if volume > prev_vol:
                    raise ValueError(f"{symbol} 수량 부족: 필요 {volume}, 보유 {prev_vol}")

                proceeds = price * volume
                fee_krw = proceeds * fee
                self._krw += proceeds - fee_krw
                new_vol = prev_vol - volume
                if new_vol <= 1e-12:
                    self._positions.pop(symbol, None)
                else:
                    self._positions[symbol] = (new_vol, prev_avg)
            else:
                raise ValueError(f"알 수 없는 side: {side}")

    async def total_equity_krw(self, prices: dict[str, float] | None = None) -> float:
        """
        총 자산 평가액 (KRW + 코인 시가).

        Args:
            prices: symbol -> 현재가 (없으면 평단가 사용)
        """
        async with TimedLock(self._lock, self._timeout()):
            equity = self._krw
            for sym, (vol, avg) in self._positions.items():
                px = (prices or {}).get(sym, avg)
                equity += vol * px
            return equity

    async def daily_pnl_pct(self, prices: dict[str, float] | None = None) -> float:
        """당일 누적 손익률 (%)."""
        equity = await self.total_equity_krw(prices)
        if self._day_start_equity <= 0:
            return 0.0
        return (equity - self._day_start_equity) / self._day_start_equity

    async def reconcile(self, force: bool = False) -> None:
        """
        업비트 REST API로 잔고 강제 보정 (Reconciliation).

        DRY_RUN / LIVE에서만 REST 호출. MOCK은 스킵.
        """
        if TRADING_MODE == TradingMode.MOCK and not force:
            return

        if TRADING_MODE == TradingMode.MOCK:
            return

        def _fetch_balances() -> list[dict]:
            client = pyupbit.Upbit(UPBIT_ACCESS_KEY, UPBIT_SECRET_KEY)
            return client.get_balances() or []

        try:
            balances = await asyncio.to_thread(_fetch_balances)
        except Exception as exc:
            logger.error("REST reconcile 실패: %s", exc)
            return

        async with TimedLock(self._lock, self._timeout()):
            self._positions.clear()
            for item in balances:
                currency = item.get("currency", "")
                balance = float(item.get("balance", 0) or 0)
                avg = float(item.get("avg_buy_price", 0) or 0)

                if currency == "KRW":
                    self._krw = balance
                elif balance > 0:
                    self._positions[currency] = (balance, avg)

        logger.info(
            "Reconcile 완료 — KRW=%.0f, positions=%d",
            self._krw,
            len(self._positions),
        )

    async def reconcile_loop(self) -> None:
        """1분 주기 reconcile 백그라운드 코루틴."""
        interval = int(get_param("reconcile_interval_sec", 60))
        while True:
            await asyncio.sleep(interval)
            try:
                await self.reconcile()
            except LockTimeoutError:
                logger.error("reconcile_loop 락 타임아웃")
            except Exception:
                logger.exception("reconcile_loop 예외")

    async def snapshot_dict(self) -> dict:
        """스냅샷용 dict (shutdown 시 저장)."""
        async with TimedLock(self._lock, self._timeout()):
            positions = {
                sym: {"volume": v, "avg_price": a}
                for sym, (v, a) in self._positions.items()
            }
            return {"krw": self._krw, "positions": positions}

    @staticmethod
    def symbol_from_market(market: str) -> str:
        """KRW-BTC → BTC."""
        return symbol_from_ticker(market)

"""
원자성이 보장되며 실전 서버와 실시간 동기화되는 잔고 및 평단가 트래커 (SSOT).

잔고·보유 수량·평단가는 이 모듈에서만 수정하며,
LIVE 모드에서만 매 1분 REST reconcile로 업비트 서버와 강제 보정합니다.
MOCK / DRY_RUN 은 가상 KRW(MOCK_INITIAL_KRW, 기본 1,000만 원)를 사용합니다.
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

# symbol -> (volume, avg_price, strategy_id, entry_ts_ms)
_PositionRow = tuple[float, float, str, int]


@dataclass(slots=True)
class Position:
    """단일 코인 포지션 스냅샷."""

    symbol: str
    volume: float
    avg_price: float
    strategy_id: str = ""
    entry_ts_ms: int = 0


class PositionTracker:
    """
    Single Source of Truth — KRW 잔고 및 코인 포지션 관리.

    모든 mutate는 TimedLock(200ms)으로 보호됩니다.
    """

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        if TRADING_MODE in (TradingMode.MOCK, TradingMode.DRY_RUN):
            self._krw: float = MOCK_INITIAL_KRW
        else:
            self._krw = 0.0
        self._positions: dict[str, _PositionRow] = {}
        self._day_start_equity: float = self._krw
        self._initialized = False

    async def initialize(self) -> None:
        """
        시작 시 잔고 초기화.

        MOCK / DRY_RUN: 가상 1,000만 원, REST 미호출.
        LIVE: REST reconcile 후 일일 기준 자산 설정.
        """
        if TRADING_MODE in (TradingMode.MOCK, TradingMode.DRY_RUN):
            async with TimedLock(self._lock, self._timeout()):
                self._krw = MOCK_INITIAL_KRW
                self._positions.clear()
            self._day_start_equity = self._krw
            self._initialized = True
            logger.info(
                "%s 초기화 — 가상 KRW=%.0f",
                TRADING_MODE.value,
                self._krw,
            )
            return

        await self.reconcile(force=True)
        self._day_start_equity = await self.total_equity_krw()
        self._initialized = True

    def _timeout(self) -> float:
        return float(get_param("lock_timeout_sec", 0.2))

    @staticmethod
    def _row_to_position(symbol: str, row: _PositionRow) -> Position:
        vol, avg, strat, entry_ts = row
        return Position(
            symbol=symbol,
            volume=vol,
            avg_price=avg,
            strategy_id=strat,
            entry_ts_ms=entry_ts,
        )

    async def get_krw(self) -> float:
        """원화 잔고 조회."""
        async with TimedLock(self._lock, self._timeout()):
            return self._krw

    async def get_position(self, symbol: str) -> Position:
        """코인 포지션 조회."""
        symbol = symbol.upper()
        async with TimedLock(self._lock, self._timeout()):
            row = self._positions.get(symbol, (0.0, 0.0, "", 0))
            return self._row_to_position(symbol, row)

    async def get_all_positions(self) -> dict[str, Position]:
        """전체 포지션 스냅샷."""
        async with TimedLock(self._lock, self._timeout()):
            return {
                sym: self._row_to_position(sym, row)
                for sym, row in self._positions.items()
                if row[0] > 0
            }

    async def force_remove_position(self, symbol: str) -> Position | None:
        """호가 불가 유령 포지션 — SSOT에서 pop (KRW 미정산, DRY_RUN 전용)."""
        symbol = symbol.upper()
        async with TimedLock(self._lock, self._timeout()):
            row = self._positions.pop(symbol, None)
            if row is None or row[0] <= 0:
                return None
            return self._row_to_position(symbol, row)

    async def count_open_by_strategy(self, strategy_id: str) -> int:
        """전략별 오픈 포지션 수."""
        strategy_id = strategy_id.strip()
        if not strategy_id:
            return 0
        async with TimedLock(self._lock, self._timeout()):
            return sum(
                1
                for vol, _, strat, _ in self._positions.values()
                if vol > 0 and strat == strategy_id
            )

    async def set_position_meta(
        self,
        symbol: str,
        strategy_id: str,
        entry_ts_ms: int,
    ) -> None:
        """체결 후 전략 메타만 갱신 (잔고는 변경하지 않음)."""
        symbol = symbol.upper()
        async with TimedLock(self._lock, self._timeout()):
            row = self._positions.get(symbol)
            if row is None or row[0] <= 0:
                return
            vol, avg, _, _ = row
            self._positions[symbol] = (vol, avg, strategy_id, entry_ts_ms)

    async def compute_dynamic_order_krw(
        self,
        price_feed: dict[str, float],
        max_targets: int | None = None,
        min_buffer: float | None = None,
    ) -> float | None:
        """
        (총자산 - 예비버퍼) / max_targets 분할 주문 금액.

        KRW 잔고가 주문 후에도 min_buffer 이상 남아야 합니다.
        """
        max_t = max_targets if max_targets is not None else int(
            get_param("scanner_max_targets", 7)
        )
        buffer = (
            min_buffer
            if min_buffer is not None
            else float(get_param("min_cash_buffer_krw", 500_000))
        )
        min_order = float(get_param("min_order_krw", 5000))

        prices: dict[str, float] = {}
        for market, px in price_feed.items():
            if px > 0:
                prices[self.symbol_from_market(market)] = px

        async with TimedLock(self._lock, self._timeout()):
            equity = self._krw
            for sym, (vol, avg, _, _) in self._positions.items():
                px = prices.get(sym, avg)
                equity += vol * px
            deployable = max(equity - buffer, 0.0)
            if max_t <= 0:
                return None
            order_krw = deployable / max_t
            krw = self._krw
            if krw - order_krw < buffer:
                logger.warning(
                    "예비 버퍼 가드 — KRW=%.0f order=%.0f buffer=%.0f",
                    krw,
                    order_krw,
                    buffer,
                )
                return None
            if order_krw < min_order:
                logger.warning(
                    "최소 주문 미달 — order_krw=%.0f min=%.0f",
                    order_krw,
                    min_order,
                )
                return None
            return order_krw

    async def apply_fill(
        self,
        symbol: str,
        side: str,
        price: float,
        volume: float,
        fee_rate: float | None = None,
        strategy_id: str = "",
        entry_ts_ms: int = 0,
    ) -> None:
        """
        체결 결과를 SSOT에 반영합니다.

        Args:
            symbol: BTC
            side: BID(매수) / ASK(매도)
            price: 체결가
            volume: 체결량
            fee_rate: 수수료율 (기본 trading_params)
            strategy_id: BID 시 포지션 메타
            entry_ts_ms: BID 시 진입 시각(ms)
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
                prev_vol, prev_avg, _, _ = self._positions.get(
                    symbol, (0.0, 0.0, "", 0)
                )
                new_vol = prev_vol + net_volume
                if new_vol > 0:
                    new_avg = (prev_avg * prev_vol + price * net_volume) / new_vol
                else:
                    new_avg = price
                self._positions[symbol] = (
                    new_vol,
                    new_avg,
                    strategy_id,
                    entry_ts_ms,
                )

            elif side == "ASK":
                prev_vol, prev_avg, _, _ = self._positions.get(
                    symbol, (0.0, 0.0, "", 0)
                )
                if volume > prev_vol:
                    raise ValueError(
                        f"{symbol} 수량 부족: 필요 {volume}, 보유 {prev_vol}"
                    )

                proceeds = price * volume
                fee_krw = proceeds * fee
                self._krw += proceeds - fee_krw
                new_vol = prev_vol - volume
                if new_vol <= 1e-12:
                    self._positions.pop(symbol, None)
                else:
                    self._positions[symbol] = (new_vol, prev_avg, "", 0)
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
            for sym, (vol, avg, _, _) in self._positions.items():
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

        MOCK / DRY_RUN: REST 스킵 (가상 잔고 유지).
        LIVE: REST 조회 후 SSOT 덮어쓰기.
        """
        if TRADING_MODE == TradingMode.MOCK:
            return

        if TRADING_MODE == TradingMode.DRY_RUN:
            logger.debug(
                "DRY_RUN reconcile 스킵 — 가상 KRW 유지 (%.0f)",
                self._krw,
            )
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
                    self._positions[currency] = (balance, avg, "", 0)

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
                sym: {
                    "volume": row[0],
                    "avg_price": row[1],
                    "strategy_id": row[2],
                    "entry_ts_ms": row[3],
                }
                for sym, row in self._positions.items()
            }
            return {"krw": self._krw, "positions": positions}

    @staticmethod
    def symbol_from_market(market: str) -> str:
        """KRW-BTC → BTC."""
        return symbol_from_ticker(market)

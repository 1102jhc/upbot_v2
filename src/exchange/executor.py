"""
asyncio.Lock 기반 주문 FSM 및 가격/수량 가드 주문 집행기.

BaseExchange ABC와 MOCK / DRY_RUN / LIVE 구현체를 동일 모듈에 두어
메인 루프 수정 없이 Liskov 치환을 보장합니다.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
import uuid
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, Awaitable, Callable

if TYPE_CHECKING:
    from src.data.orderbook import OrderbookManager

import pyupbit

from config.environment import (
    TRADING_MODE,
    TradingMode,
    UPBIT_ACCESS_KEY,
    UPBIT_SECRET_KEY,
    is_shutting_down,
    symbol_from_ticker,
)
from config.trading_params import get_param
from src.core.clock import LatencyTracker, TimedLock, LockTimeoutError
from src.core.event_bus import (
    EventBus,
    EventType,
    OrderEvent,
    OrderSide,
    OrderState,
    SignalAction,
    SignalEvent,
)
from src.infrastructure.async_logger import AsyncLogger
from src.infrastructure.throttled_notifier import ThrottledNotifier
from src.infrastructure.trading_report import append_exit_row_sync, build_exit_row
from src.risk.guard import CircuitBreaker
from src.risk.position import PositionTracker
from src.strategies.exit_types import ExitContext, ExitType
from src.strategies.ids import STRAT_SPIKE_ID, STRAT_WALL_ID, STRAT_BREAKOUT_ID

logger = logging.getLogger(__name__)

_UPBIT_TICKER_URL = "https://api.upbit.com/v1/ticker"
CALC_ERROR_PNL = "[CALC_ERROR]"


def _fetch_rest_trade_price_sync(market: str) -> float | None:
    """Upbit REST ticker trade_price 1회 조회 (동기, to_thread용)."""
    import json
    import urllib.error
    import urllib.request

    if not market:
        return None
    url = f"{_UPBIT_TICKER_URL}?markets={market}"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            data = json.loads(resp.read().decode())
        if not isinstance(data, list) or not data:
            return None
        price = float(data[0].get("trade_price", 0) or 0)
        return price if price > 0 else None
    except (urllib.error.URLError, json.JSONDecodeError, OSError, ValueError) as exc:
        logger.warning("REST trade_price 조회 실패 [%s]: %s", market, exc)
        return None


_STRATEGY_SLOT_LIMITS: dict[str, str] = {
    STRAT_WALL_ID: "strat_wall_max_slots",
    STRAT_SPIKE_ID: "strat_spike_max_slots",
    STRAT_BREAKOUT_ID: "strat_breakout_max_slots",
}


def _format_fill_log_label(strategy_id: str, side: str) -> str:
    sid = (strategy_id or "").strip() or "UNKNOWN"
    action = "매수" if side.upper() == "BID" else "매도"
    return f"[{sid} {action} 체결]"


def _format_exit_fill_label(ctx: ExitContext) -> str:
    sid = (ctx.strategy_id or "").strip() or "UNKNOWN"
    if ctx.exit_reason == "vol_accel_tp":
        return f"[변동성 칼익절] {sid}"
    if ctx.exit_type == ExitType.TRAILING_STOP:
        return f"[전략 익절] {sid}"
    if ctx.is_strategic:
        if ctx.exit_type == ExitType.STOP_LOSS:
            return f"[전략 손절] {sid}"
        if ctx.exit_type == ExitType.TAKE_PROFIT:
            return f"[전략 매도] {sid}"
        return f"[전략 매도] {sid}"
    return f"[🚨 긴급 청산] {sid}"

# 2025-07 KRW 마켓 호가 단위 fallback 테이블 (price_threshold, tick_size)
_TICK_SIZE_TABLE: list[tuple[float, float]] = [
    (2_000_000, 1000),
    (1_000_000, 1000),
    (500_000, 500),
    (100_000, 100),
    (50_000, 50),
    (10_000, 10),
    (5_000, 5),
    (1_000, 1),
    (100, 1),
    (0, 0.1),
]

# 주문 REST rate limit: 초당 8회 → 125ms 간격
_ORDER_MIN_INTERVAL_SEC = 0.125

ORDER_DEFERRED_NO_QUOTE: dict[str, Any] = {"deferred": True, "reason": "no_quote"}


def is_order_deferred(result: dict[str, Any] | None) -> bool:
    return isinstance(result, dict) and result.get("deferred") is True


def floor_to_tick(price: float, tick: float) -> float:
    """호가 단위에 맞게 math.floor 절사."""
    if tick <= 0:
        return price
    return math.floor(price / tick) * tick


def tick_size_for_price(price: float) -> float:
    """가격대별 호가 단위 (fallback)."""
    for threshold, tick in _TICK_SIZE_TABLE:
        if price >= threshold:
            return tick
    return 0.1


class BaseExchange(ABC):
    """거래소 추상 인터페이스 — MOCK / DRY_RUN / LIVE 치환 가능."""

    @abstractmethod
    async def buy_market_order(
        self, market: str, amount_krw: float
    ) -> dict[str, Any] | None:
        """시장가 매수 (KRW 금액)."""

    @abstractmethod
    async def sell_market_order(
        self, market: str, volume: float
    ) -> dict[str, Any] | None:
        """시장가 매도 (코인 수량)."""

    @abstractmethod
    async def cancel_all_open_orders(self, market: str | None = None) -> int:
        """미체결 주문 전량 취소 — 취소 건수 반환."""

    @abstractmethod
    async def get_open_orders(self, market: str | None = None) -> list[dict]:
        """미체결 주문 목록."""


class MockExchange(BaseExchange):
    """
    MOCK 거래소 — 초경량 오더 매칭 엔진.

    호가창 잔량과 체결 조건을 비교하여 논리적 체결만 허용합니다.
    """

    def __init__(
        self,
        position: PositionTracker,
        orderbook_snapshot: dict[str, dict] | None = None,
    ) -> None:
        self._position = position
        self._orderbook: dict[str, dict] = orderbook_snapshot or {}
        self._open_orders: list[dict] = []

    def update_orderbook(self, market: str, snapshot: dict) -> None:
        """호가 스냅샷 갱신 (orderbook manager에서 호출)."""
        self._orderbook[market] = snapshot

    async def buy_market_order(
        self, market: str, amount_krw: float
    ) -> dict[str, Any] | None:
        snap = self._orderbook.get(market, {})
        ask_price = snap.get("best_ask_price", 0.0)
        ask_size = snap.get("best_ask_size", 0.0)

        if ask_price <= 0 or ask_size <= 0:
            logger.warning("MOCK 매수 불가 — 호가 없음 [%s]", market)
            return ORDER_DEFERRED_NO_QUOTE

        volume = amount_krw / ask_price
        if volume > ask_size:
            logger.info(
                "MOCK 매수 — 호가 잔량 부족, 부분 체결 volume=%.8f", volume
            )
            volume = ask_size * 0.99

        symbol = symbol_from_ticker(market)
        await self._position.apply_fill(symbol, "BID", ask_price, volume)
        return {
            "uuid": str(uuid.uuid4()),
            "market": market,
            "side": "bid",
            "price": ask_price,
            "volume": volume,
            "executed_volume": volume,
        }

    async def sell_market_order(
        self, market: str, volume: float
    ) -> dict[str, Any] | None:
        snap = self._orderbook.get(market, {})
        bid_price = snap.get("best_bid_price", 0.0)
        bid_size = snap.get("best_bid_size", 0.0)

        if bid_price <= 0:
            logger.debug("MOCK 매도 불가 — 호가 없음 [%s]", market)
            return ORDER_DEFERRED_NO_QUOTE

        exec_vol = min(volume, bid_size * 0.99) if bid_size > 0 else volume
        symbol = symbol_from_ticker(market)
        await self._position.apply_fill(symbol, "ASK", bid_price, exec_vol)
        return {
            "uuid": str(uuid.uuid4()),
            "market": market,
            "side": "ask",
            "price": bid_price,
            "volume": exec_vol,
            "executed_volume": exec_vol,
        }

    async def cancel_all_open_orders(self, market: str | None = None) -> int:
        before = len(self._open_orders)
        if market:
            self._open_orders = [
                o for o in self._open_orders if o.get("market") != market
            ]
        else:
            self._open_orders.clear()
        return before - len(self._open_orders)

    async def get_open_orders(self, market: str | None = None) -> list[dict]:
        if market:
            return [o for o in self._open_orders if o.get("market") == market]
        return list(self._open_orders)


class DryRunExchange(BaseExchange):
    """
    DRY_RUN — 실시세 WebSocket 호가창 기반 가상 체결 + 슬리피지.

    OrderbookManager SSOT 우선, 스냅샷 공백 시 price_feed 즉시 폴백.
    """

    _FALLBACK_LIQ_SIZE: float = 1e9

    def __init__(
        self,
        position: PositionTracker,
        price_feed: dict[str, float],
    ) -> None:
        self._position = position
        self._prices = price_feed
        self._orderbook_mgr: OrderbookManager | None = None
        self._virtual_orders: list[dict] = []

    def set_orderbook_manager(self, mgr: OrderbookManager) -> None:
        """실시간 호가 SSOT(OrderbookManager) 주입."""
        self._orderbook_mgr = mgr

    def update_price(self, market: str, price: float) -> None:
        self._prices[market] = price

    async def _get_orderbook_snapshot(self, market: str) -> Any | None:
        if self._orderbook_mgr is None:
            return None
        return await self._orderbook_mgr.get_snapshot(market)

    @staticmethod
    def _apply_slippage_and_tick(
        base_price: float, side: str
    ) -> float | None:
        if base_price <= 0:
            return None
        slip = float(get_param("slippage_pct", 0.0005))
        if side == "bid":
            raw = base_price * (1 + slip)
        else:
            raw = base_price * (1 - slip)
        tick = tick_size_for_price(raw)
        return floor_to_tick(raw, tick)

    async def _resolve_bid_levels(
        self, market: str
    ) -> tuple[tuple[tuple[float, float], ...], str] | None:
        snap = await self._get_orderbook_snapshot(market)
        if snap is not None:
            levels = snap.bid_levels or (
                ((snap.best_bid_price, snap.best_bid_size),)
                if snap.best_bid_price > 0 and snap.best_bid_size > 0
                else ()
            )
            if levels:
                return levels, "orderbook"
        feed = self._prices.get(market, 0.0)
        if feed > 0:
            return ((feed, self._FALLBACK_LIQ_SIZE),), "price_feed"
        return None

    async def _resolve_ask_levels(
        self, market: str
    ) -> tuple[tuple[tuple[float, float], ...], str] | None:
        snap = await self._get_orderbook_snapshot(market)
        if snap is not None:
            levels = snap.ask_levels or (
                ((snap.best_ask_price, snap.best_ask_size),)
                if snap.best_ask_price > 0 and snap.best_ask_size > 0
                else ()
            )
            if levels:
                return levels, "orderbook"
        feed = self._prices.get(market, 0.0)
        if feed > 0:
            return ((feed, self._FALLBACK_LIQ_SIZE),), "price_feed"
        return None

    @classmethod
    def _walk_fill_sell(
        cls,
        bid_levels: tuple[tuple[float, float], ...],
        volume: float,
    ) -> tuple[float, float, int] | None:
        if volume <= 0 or not bid_levels:
            return None
        remaining = volume
        notional = 0.0
        filled = 0.0
        idx = 0
        last_bid_price = bid_levels[0][0]
        levels = list(bid_levels)
        levels_used = 0

        while remaining > 1e-12:
            if idx < len(levels):
                px, sz = levels[idx]
                idx += 1
                last_bid_price = px
                levels_used += 1
            else:
                if last_bid_price <= 0:
                    break
                tick = tick_size_for_price(last_bid_price)
                last_bid_price = max(last_bid_price - tick, tick * 0.5)
                px, sz = last_bid_price, remaining
                levels_used += 1

            take = min(remaining, sz)
            if take <= 0:
                continue
            fill_px = cls._apply_slippage_and_tick(px, "ask")
            if fill_px is None or fill_px <= 0:
                continue
            notional += fill_px * take
            filled += take
            remaining -= take

        if filled <= 0:
            return None
        return notional / filled, filled, levels_used

    @classmethod
    def _walk_fill_buy(
        cls,
        ask_levels: tuple[tuple[float, float], ...],
        amount_krw: float,
    ) -> tuple[float, float, int] | None:
        if amount_krw <= 0 or not ask_levels:
            return None
        remaining_krw = amount_krw
        notional = 0.0
        filled_vol = 0.0
        idx = 0
        last_ask_price = ask_levels[0][0]
        levels = list(ask_levels)
        levels_used = 0

        while remaining_krw > 1e-8:
            if idx < len(levels):
                px, sz = levels[idx]
                idx += 1
                last_ask_price = px
                levels_used += 1
            else:
                if last_ask_price <= 0:
                    break
                tick = tick_size_for_price(last_ask_price)
                last_ask_price = last_ask_price + tick
                px, sz = last_ask_price, remaining_krw / last_ask_price
                levels_used += 1

            fill_px = cls._apply_slippage_and_tick(px, "bid")
            if fill_px is None or fill_px <= 0:
                continue
            max_vol = remaining_krw / fill_px
            take = min(sz, max_vol)
            if take <= 0:
                continue
            cost = take * fill_px
            notional += cost
            filled_vol += take
            remaining_krw -= cost

        if filled_vol <= 0:
            return None
        return notional / filled_vol, filled_vol, levels_used

    async def buy_market_order(
        self, market: str, amount_krw: float
    ) -> dict[str, Any] | None:
        resolved = await self._resolve_ask_levels(market)
        if resolved is None:
            logger.debug("DRY_RUN 매수 불가 — 호가·price_feed 없음 [%s]", market)
            return ORDER_DEFERRED_NO_QUOTE

        ask_levels, source = resolved
        top_ask_price = ask_levels[0][0]
        fill_result = self._walk_fill_buy(ask_levels, amount_krw)
        if fill_result is None:
            return ORDER_DEFERRED_NO_QUOTE

        fill_price, volume, levels_used = fill_result
        symbol = symbol_from_ticker(market)
        await self._position.apply_fill(symbol, "BID", fill_price, volume)
        if source == "price_feed":
            logger.info(
                "DRY_RUN price_feed 폴백 BID [%s] base=%.0f fill=%.0f vol=%.8f levels=%d",
                market,
                top_ask_price,
                fill_price,
                volume,
                levels_used,
            )
        else:
            logger.info(
                "DRY_RUN 가상 매수 [%s] ask=%.0f fill=%.0f vol=%.8f levels=%d",
                market,
                top_ask_price,
                fill_price,
                volume,
                levels_used,
            )
        return {
            "uuid": f"dry-{uuid.uuid4()}",
            "market": market,
            "side": "bid",
            "price": fill_price,
            "volume": volume,
            "executed_volume": volume,
            "dry_run": True,
        }

    async def sell_market_order(
        self, market: str, volume: float
    ) -> dict[str, Any] | None:
        resolved = await self._resolve_bid_levels(market)
        if resolved is None:
            logger.debug("DRY_RUN 매도 불가 — 호가·price_feed 없음 [%s]", market)
            return ORDER_DEFERRED_NO_QUOTE

        bid_levels, source = resolved
        top_bid_price = bid_levels[0][0]
        fill_result = self._walk_fill_sell(bid_levels, volume)
        if fill_result is None:
            return ORDER_DEFERRED_NO_QUOTE

        fill_price, exec_vol, levels_used = fill_result
        symbol = symbol_from_ticker(market)
        await self._position.apply_fill(symbol, "ASK", fill_price, exec_vol)
        if source == "price_feed":
            logger.info(
                "DRY_RUN price_feed 폴백 ASK [%s] base=%.0f fill=%.0f vol=%.8f levels=%d",
                market,
                top_bid_price,
                fill_price,
                exec_vol,
                levels_used,
            )
        else:
            logger.info(
                "DRY_RUN 가상 매도 [%s] bid=%.0f fill=%.0f vol=%.8f levels=%d",
                market,
                top_bid_price,
                fill_price,
                exec_vol,
                levels_used,
            )
        return {
            "uuid": f"dry-{uuid.uuid4()}",
            "market": market,
            "side": "ask",
            "price": fill_price,
            "volume": exec_vol,
            "executed_volume": exec_vol,
            "dry_run": True,
        }

    async def cancel_all_open_orders(self, market: str | None = None) -> int:
        before = len(self._virtual_orders)
        if market:
            self._virtual_orders = [
                o for o in self._virtual_orders if o.get("market") != market
            ]
        else:
            self._virtual_orders.clear()
        return before - len(self._virtual_orders)

    async def get_open_orders(self, market: str | None = None) -> list[dict]:
        return []


class LiveExchange(BaseExchange):
    """LIVE — pyupbit REST (asyncio.to_thread)."""

    def __init__(self) -> None:
        self._client = pyupbit.Upbit(UPBIT_ACCESS_KEY, UPBIT_SECRET_KEY)
        self._order_sem = asyncio.Semaphore(8)

    async def _rate_limited_call(self, fn: Any, *args: Any) -> Any:
        async with self._order_sem:
            result = await asyncio.to_thread(fn, *args)
            await asyncio.sleep(_ORDER_MIN_INTERVAL_SEC)
            return result

    async def buy_market_order(
        self, market: str, amount_krw: float
    ) -> dict[str, Any] | None:
        try:
            result = await self._rate_limited_call(
                self._client.buy_market_order, market, amount_krw
            )
            return result if isinstance(result, dict) else {"raw": result}
        except Exception as exc:
            logger.error("LIVE 매수 실패 [%s]: %s", market, exc)
            return None

    async def sell_market_order(
        self, market: str, volume: float
    ) -> dict[str, Any] | None:
        try:
            result = await self._rate_limited_call(
                self._client.sell_market_order, market, volume
            )
            return result if isinstance(result, dict) else {"raw": result}
        except Exception as exc:
            logger.error("LIVE 매도 실패 [%s]: %s", market, exc)
            return None

    async def cancel_all_open_orders(self, market: str | None = None) -> int:
        try:
            orders = await self._rate_limited_call(
                self._client.get_order, market or "KRW-BTC", state="wait"
            )
            if not orders:
                return 0
            if isinstance(orders, dict):
                orders = [orders]
            count = 0
            for order in orders:
                uuid_val = order.get("uuid")
                if uuid_val:
                    await self._rate_limited_call(
                        self._client.cancel_order, uuid_val
                    )
                    count += 1
            return count
        except Exception as exc:
            logger.error("LIVE 미체결 취소 실패: %s", exc)
            return 0

    async def get_open_orders(self, market: str | None = None) -> list[dict]:
        try:
            result = await self._rate_limited_call(
                self._client.get_order, market or "KRW-BTC", state="wait"
            )
            if not result:
                return []
            if isinstance(result, dict):
                return [result]
            return list(result)
        except Exception:
            return []


def create_exchange(
    position: PositionTracker,
    price_feed: dict[str, float] | None = None,
    orderbook_snapshot: dict[str, dict] | None = None,
) -> BaseExchange:
    """TRADING_MODE에 따라 Exchange 구현체 생성 (Factory)."""
    if TRADING_MODE == TradingMode.MOCK:
        return MockExchange(position, orderbook_snapshot or {})
    if TRADING_MODE == TradingMode.DRY_RUN:
        return DryRunExchange(position, price_feed or {})
    return LiveExchange()


class OrderFSM:
    """
    주문 유한 상태 기계.

    PENDING_SUBMIT → OPEN → FILLED | CANCELED
    미체결 주문 존재 시 동일 시그널 중복 주문 차단.
    """

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._active: dict[str, OrderState] = {}  # market -> state

    async def can_submit(self, market: str) -> bool:
        """새 주문 제출 가능 여부."""
        async with TimedLock(self._lock, 0.2):
            state = self._active.get(market)
            if state in (OrderState.PENDING_SUBMIT, OrderState.OPEN):
                return False
            return True

    async def transition(self, market: str, new_state: OrderState) -> None:
        async with TimedLock(self._lock, 0.2):
            if new_state in (OrderState.FILLED, OrderState.CANCELED):
                self._active.pop(market, None)
            else:
                self._active[market] = new_state

    async def has_active_order(self, market: str) -> bool:
        async with TimedLock(self._lock, 0.2):
            return self._active.get(market) in (
                OrderState.PENDING_SUBMIT,
                OrderState.OPEN,
            )


class OrderExecutor:
    """
    시그널 → 가드 → FSM → Exchange adapter 주문 집행기.

    Graceful shutdown 시 cancel + liquidate API 제공.
    """

    def __init__(
        self,
        bus: EventBus,
        exchange: BaseExchange,
        position: PositionTracker,
        guard: CircuitBreaker,
        latency: LatencyTracker,
        async_logger: AsyncLogger,
        price_feed: dict[str, float],
        tick_sizes: dict[str, float] | None = None,
        allowed_markets_provider: Callable[[], set[str]] | None = None,
        on_market_flattened: Callable[[str], Awaitable[None]] | None = None,
        notifier: ThrottledNotifier | None = None,
    ) -> None:
        self._bus = bus
        self._exchange = exchange
        self._position = position
        self._guard = guard
        self._latency = latency
        self._logger = async_logger
        self._prices = price_feed
        self._tick_sizes = tick_sizes or {}
        self._fsm = OrderFSM()
        self._allowed_markets_provider = allowed_markets_provider
        self._on_market_flattened = on_market_flattened
        self._notifier = notifier
        self._sl_reentry_until: dict[str, float] = {}

    async def load_tick_sizes(self, markets: list[str]) -> None:
        """REST /v1/orderbook/instruments로 tick_size 캐시."""

        def _fetch() -> dict[str, float]:
            import json as _json
            import urllib.request

            result: dict[str, float] = {}
            for m in markets:
                try:
                    url = (
                        "https://api.upbit.com/v1/orderbook/instruments"
                        f"?markets={m}"
                    )
                    with urllib.request.urlopen(url, timeout=5) as resp:
                        data = _json.loads(resp.read().decode())
                    if data and isinstance(data, list):
                        ts = float(data[0].get("tick_size", 0))
                        if ts > 0:
                            result[m] = ts
                except Exception:
                    pass
            return result

        if TRADING_MODE in (TradingMode.MOCK, TradingMode.DRY_RUN):
            return

        fetched = await asyncio.to_thread(_fetch)
        self._tick_sizes.update(fetched)
        logger.info("tick_size 캐시: %s", self._tick_sizes)

    def _get_tick(self, market: str, price: float) -> float:
        return self._tick_sizes.get(market) or tick_size_for_price(price)

    async def _fetch_rest_trade_price(self, market: str) -> float | None:
        return await asyncio.to_thread(_fetch_rest_trade_price_sync, market)

    async def handle_signal(self, signal: SignalEvent) -> None:
        """SignalEvent 소비 — 주문 집행."""
        if signal.action == SignalAction.HOLD:
            return

        if is_shutting_down():
            logger.info("🛑 [시스템 정지] 시그널 거절 [%s]", signal.market)
            return

        if not await self._guard.can_trade():
            logger.warning(
                "🛑 [시스템 정지] 시그널 거절 [%s] (CircuitBreaker)",
                signal.market,
            )
            return

        if not await self._fsm.can_submit(signal.market):
            logger.info("FSM — 중복 주문 차단 [%s]", signal.market)
            return

        if self._allowed_markets_provider is not None:
            allowed = self._allowed_markets_provider()
            if allowed and signal.market not in allowed:
                max_targets = int(get_param("scanner_max_targets", 7))
                if (
                    signal.action == SignalAction.BUY
                    and len(allowed) >= max_targets
                ):
                    logger.warning(
                        "⚠️ [슬롯 초과] %s 매수 기각", signal.market
                    )
                else:
                    logger.debug(
                        "허용 종목 외 시그널 차단 [%s]", signal.market
                    )
                return

        min_krw = float(get_param("min_order_krw", 5000))

        if signal.action == SignalAction.BUY:
            if is_shutting_down():
                return

            strat = (signal.strategy_id or "").strip()
            if strat in _STRATEGY_SLOT_LIMITS:
                limit = int(get_param(_STRATEGY_SLOT_LIMITS[strat], 0))
                open_count = await self._position.count_open_by_strategy(strat)
                if open_count >= limit:
                    logger.warning(
                        "⚠️ [%s 슬롯 초과] %s 매수 기각 (%d/%d)",
                        strat,
                        signal.market,
                        open_count,
                        limit,
                    )
                    return

            symbol = symbol_from_ticker(signal.market)
            pos = await self._position.get_position(symbol)
            if pos.volume > 0:
                logger.debug(
                    "이미 보유 중 — 매수 스킵 [%s] vol=%.8f",
                    signal.market,
                    pos.volume,
                )
                return

            reentry_sec = float(get_param("strat_reentry_cooldown_sec", 1800))
            reentry_until = self._sl_reentry_until.get(symbol, 0.0)
            if reentry_sec > 0 and time.monotonic() < reentry_until:
                logger.warning(
                    "SL 재진입 쿨다운 [%s] %.0fs 남음",
                    signal.market,
                    reentry_until - time.monotonic(),
                )
                return

            order_krw = await self._position.compute_dynamic_order_krw(
                self._prices
            )
            if order_krw is None:
                return

            buffer = float(get_param("min_cash_buffer_krw", 500_000))
            krw = await self._position.get_krw()
            if krw - order_krw < buffer:
                logger.warning(
                    "예비 버퍼 가드 — KRW=%.0f order=%.0f buffer=%.0f",
                    krw,
                    order_krw,
                    buffer,
                )
                return

            await self._execute_buy(
                signal.market,
                order_krw,
                min_krw,
                strategy_id=strat,
            )
        elif signal.action == SignalAction.SELL:
            await self._execute_sell(signal.market)

    async def close_position(self, market: str, ctx: ExitContext) -> bool:
        """exit_monitor 전용 — exit 메타 포함 매도."""
        return await self._execute_sell(market, ctx=ctx)

    async def force_evict_ghost_position(
        self, market: str, ctx: ExitContext
    ) -> bool:
        """호가 부재 유령 포지션 — REST trade_price 정산 또는 CALC_ERROR."""
        symbol = symbol_from_ticker(market)
        pos = await self._position.get_position(symbol)
        if pos.volume <= 0:
            return False

        strat = pos.strategy_id or ctx.strategy_id
        avg_buy_price = pos.avg_price
        volume = pos.volume
        exit_reason = ctx.exit_reason or "no_quote"
        calc_error = False
        fill_price = 0.0
        pnl_value: float | str = 0.0

        rest_price = await self._fetch_rest_trade_price(market)

        if rest_price and rest_price > 0:
            try:
                await self._position.apply_fill(symbol, "ASK", rest_price, volume)
                self._prices[market] = rest_price
                fill_price = rest_price
                pnl_value = (
                    (rest_price - avg_buy_price) / avg_buy_price
                    if avg_buy_price > 0
                    else 0.0
                )
                logger.warning(
                    "유령 포지션 REST 정산 [%s] price=%.0f vol=%.8f pnl=%.2f%% strategy=%s",
                    market,
                    fill_price,
                    volume,
                    float(pnl_value) * 100.0,
                    strat,
                )
            except Exception as exc:
                logger.critical(
                    "FEED_ERROR [%s] apply_fill 실패 — PnL=%s: %s",
                    market,
                    CALC_ERROR_PNL,
                    exc,
                )
                removed = await self._position.force_remove_position(symbol)
                if removed is None:
                    return False
                calc_error = True
                volume = removed.volume
                exit_reason = f"{exit_reason}|settle_failed"
                pnl_value = CALC_ERROR_PNL
        else:
            logger.critical(
                "FEED_ERROR [%s] REST 가격 조회 실패 — PnL=%s",
                market,
                CALC_ERROR_PNL,
            )
            removed = await self._position.force_remove_position(symbol)
            if removed is None:
                return False
            calc_error = True
            volume = removed.volume
            exit_reason = f"{exit_reason}|rest_price_failed"
            pnl_value = CALC_ERROR_PNL

        report_row = build_exit_row(
            market=market,
            strategy_id=strat,
            price=fill_price,
            volume=volume,
            pnl_pct=pnl_value,  # type: ignore[arg-type]
            exit_type=ExitType.FEED_ERROR.value,
            exit_reason=exit_reason,
            mode=TRADING_MODE.value,
        )
        await asyncio.to_thread(append_exit_row_sync, report_row)
        await self._logger.log_trade(
            {
                "market": market,
                "side": "ASK",
                "price": fill_price,
                "volume": volume,
                "amount_krw": fill_price * volume,
                "mode": TRADING_MODE.value,
                "strategy_id": strat,
                "exit_type": ExitType.FEED_ERROR.value,
                "exit_reason": exit_reason,
                "pnl_pct": pnl_value,
                "extra": {
                    "exit_type": ExitType.FEED_ERROR.value,
                    "exit_reason": exit_reason,
                    "pnl_pct": pnl_value,
                    "ghost_evict": True,
                    "calc_error": calc_error,
                },
            }
        )
        if calc_error:
            if self._notifier:
                await self._notifier.send_immediate(
                    f"유령 포지션 강제 제거 [{market}] FEED_ERROR PnL={CALC_ERROR_PNL}"
                )
        elif self._notifier:
            await self._notifier.send_trade_fill(
                TRADING_MODE.value,
                market,
                "ASK",
                fill_price=fill_price,
                fill_volume=volume,
                avg_buy_price=avg_buy_price,
                strategy_id=strat,
            )
        if self._on_market_flattened is not None:
            await self._on_market_flattened(market)
        return True

    async def liquidate_market(self, market: str) -> None:
        """하위 호환 — ctx 없이 shutdown 등에서 사용."""
        await self._execute_sell(market)

    async def _execute_buy(
        self,
        market: str,
        amount_krw: float,
        min_krw: float,
        strategy_id: str = "",
    ) -> None:
        if amount_krw < min_krw:
            logger.warning("최소 주문 금액 미달: %.0f < %.0f", amount_krw, min_krw)
            return

        price = self._prices.get(market, 0.0)
        tick = self._get_tick(market, price)
        guarded_price = floor_to_tick(price, tick) if price > 0 else price

        await self._fsm.transition(market, OrderState.PENDING_SUBMIT)
        self._latency.mark_egress_start(market)

        result = await self._exchange.buy_market_order(market, amount_krw)
        egress_ns = self._latency.mark_egress(market)
        await self._latency.check_and_notify_breach()

        if result and not is_order_deferred(result):
            fill_price = float(result.get("price", guarded_price) or guarded_price)
            fill_volume = float(result.get("volume", 0) or 0)
            await self._fsm.transition(market, OrderState.FILLED)
            await self._guard.record_order_success()
            logger.info(
                "%s %s price=%s vol=%s mode=%s",
                _format_fill_log_label(strategy_id, "BID"),
                market,
                fill_price,
                fill_volume,
                TRADING_MODE.value,
            )
            symbol = symbol_from_ticker(market)
            entry_ts = int(time.time() * 1000)
            await self._position.set_position_meta(
                symbol, strategy_id, entry_ts
            )
            if self._notifier:
                await self._notifier.send_trade_fill(
                    TRADING_MODE.value,
                    market,
                    "BID",
                    fill_price=fill_price,
                    fill_volume=fill_volume,
                    strategy_id=strategy_id,
                )
            await self._bus.publish(
                EventType.ORDER,
                OrderEvent(
                    market=market,
                    side=OrderSide.BID,
                    state=OrderState.FILLED,
                    price=fill_price,
                    volume=fill_volume,
                    amount_krw=amount_krw,
                    order_uuid=str(result.get("uuid", "")),
                    message="매수 체결",
                ),
            )
            await self._logger.log_trade(
                {
                    "market": market,
                    "side": "BID",
                    "price": fill_price,
                    "volume": fill_volume,
                    "amount_krw": amount_krw,
                    "mode": TRADING_MODE.value,
                    "strategy_id": strategy_id,
                }
            )
            await self._logger.log_latency("EGRESS", market, egress_ns)
        elif is_order_deferred(result):
            await self._fsm.transition(market, OrderState.CANCELED)
            await self._guard.record_order_deferred()
            logger.debug("주문 보류(호가 지연) [%s]", market)
        else:
            await self._fsm.transition(market, OrderState.CANCELED)
            await self._guard.record_order_error()

    async def _execute_sell(
        self,
        market: str,
        ctx: ExitContext | None = None,
    ) -> bool:
        symbol = symbol_from_ticker(market)
        pos = await self._position.get_position(symbol)
        if pos.volume <= 0:
            return True

        avg_buy_price = pos.avg_price

        await self._fsm.transition(market, OrderState.PENDING_SUBMIT)
        self._latency.mark_egress_start(market)

        result = await self._exchange.sell_market_order(market, pos.volume)
        egress_ns = self._latency.mark_egress(market)

        if result and not is_order_deferred(result):
            fill_price = float(
                result.get("price", self._prices.get(market, 0)) or 0
            )
            fill_volume = float(
                result.get("executed_volume", result.get("volume", pos.volume))
                or pos.volume
            )
            await self._fsm.transition(market, OrderState.FILLED)
            await self._guard.record_order_success()
            strat = pos.strategy_id
            if ctx is not None:
                fill_label = _format_exit_fill_label(ctx)
                realized_pnl = (
                    (fill_price - avg_buy_price) / avg_buy_price
                    if avg_buy_price > 0
                    else ctx.pnl_pct
                )
            else:
                fill_label = _format_fill_log_label(strat, "ASK")
                realized_pnl = (
                    (fill_price - avg_buy_price) / avg_buy_price
                    if avg_buy_price > 0
                    else 0.0
                )
            logger.info(
                "%s %s price=%s vol=%s mode=%s",
                fill_label,
                market,
                fill_price,
                fill_volume,
                TRADING_MODE.value,
            )
            if self._notifier:
                await self._notifier.send_trade_fill(
                    TRADING_MODE.value,
                    market,
                    "ASK",
                    fill_price=fill_price,
                    fill_volume=fill_volume,
                    avg_buy_price=avg_buy_price,
                    strategy_id=strat,
                )
            await self._bus.publish(
                EventType.ORDER,
                OrderEvent(
                    market=market,
                    side=OrderSide.ASK,
                    state=OrderState.FILLED,
                    price=fill_price,
                    volume=fill_volume,
                    amount_krw=fill_price * fill_volume,
                    order_uuid=str(result.get("uuid", "")),
                    message="매도 체결",
                ),
            )
            trade_payload: dict[str, Any] = {
                "market": market,
                "side": "ASK",
                "price": fill_price,
                "volume": fill_volume,
                "amount_krw": fill_price * fill_volume,
                "mode": TRADING_MODE.value,
                "strategy_id": strat,
            }
            if ctx is not None:
                trade_payload["exit_type"] = ctx.exit_type.value
                trade_payload["exit_reason"] = ctx.exit_reason
                trade_payload["pnl_pct"] = realized_pnl
                trade_payload["extra"] = {
                    "exit_type": ctx.exit_type.value,
                    "exit_reason": ctx.exit_reason,
                    "pnl_pct": realized_pnl,
                }
                report_row = build_exit_row(
                    market=market,
                    strategy_id=strat,
                    price=fill_price,
                    volume=fill_volume,
                    pnl_pct=realized_pnl,
                    exit_type=ctx.exit_type.value,
                    exit_reason=ctx.exit_reason,
                    mode=TRADING_MODE.value,
                )
                await asyncio.to_thread(append_exit_row_sync, report_row)
            await self._logger.log_trade(trade_payload)
            await self._logger.log_latency("EGRESS", market, egress_ns)
            if ctx is not None and ctx.exit_type == ExitType.STOP_LOSS:
                cooldown = float(get_param("strat_reentry_cooldown_sec", 1800))
                if cooldown > 0:
                    self._sl_reentry_until[symbol] = time.monotonic() + cooldown
                    logger.info(
                        "SL 재진입 쿨다운 등록 [%s] %.0fs",
                        market,
                        cooldown,
                    )
            remain = await self._position.get_position(symbol)
            if remain.volume <= 0 and self._on_market_flattened is not None:
                await self._on_market_flattened(market)
            return True
        if is_order_deferred(result):
            await self._fsm.transition(market, OrderState.CANCELED)
            await self._guard.record_order_deferred()
            logger.debug("주문 보류(호가 지연) [%s]", market)
            return False
        await self._fsm.transition(market, OrderState.CANCELED)
        await self._guard.record_order_error()
        return False

    async def cancel_all_open_orders(self) -> int:
        """Graceful shutdown — 미체결 전량 취소."""
        count = await self._exchange.cancel_all_open_orders()
        logger.info("미체결 주문 %d건 취소", count)
        return count

    async def liquidate_all_positions(self) -> None:
        """보유 코인 전량 시장가 매도 — notifier·PnL 포함."""
        positions = await self._position.get_all_positions()
        for symbol, pos in positions.items():
            if pos.volume <= 0:
                continue
            market = f"KRW-{symbol}"
            mark = self._prices.get(market, pos.avg_price)
            pnl_pct = mark / pos.avg_price - 1.0 if pos.avg_price > 0 else 0.0
            ctx = ExitContext(
                strategy_id=pos.strategy_id or "UNKNOWN",
                exit_type=ExitType.TIMEOUT,
                exit_reason="shutdown",
                pnl_pct=pnl_pct,
                elapsed_sec=0.0,
                is_strategic=False,
            )
            logger.info(
                "⏱️ [🚨 긴급 청산] %s shutdown volume=%.8f",
                ctx.strategy_id,
                pos.volume,
            )
            await self._execute_sell(market, ctx=ctx)

    async def run_consumer(self, queue: asyncio.Queue[Any]) -> None:
        """SignalEvent Queue consumer 루프."""
        while True:
            event = await queue.get()
            try:
                if isinstance(event, SignalEvent):
                    await self.handle_signal(event)
            except Exception:
                logger.exception("OrderExecutor signal 처리 예외")
            finally:
                queue.task_done()

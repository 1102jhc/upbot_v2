"""
asyncio.Lock 기반 주문 FSM 및 가격/수량 가드 주문 집행기.

BaseExchange ABC와 MOCK / DRY_RUN / LIVE 구현체를 동일 모듈에 두어
메인 루프 수정 없이 Liskov 치환을 보장합니다.
"""

from __future__ import annotations

import asyncio
import logging
import math
import uuid
from abc import ABC, abstractmethod
from typing import Any, Awaitable, Callable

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
from src.risk.guard import CircuitBreaker
from src.risk.position import PositionTracker

logger = logging.getLogger(__name__)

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
            return None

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
            logger.warning("MOCK 매도 불가 — 호가 없음 [%s]", market)
            return None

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
    DRY_RUN — 실시세·실잔고 읽기, 주문은 가상 체결 + 슬리피지.

    시장가 매수 +0.05%, 매도 -0.05% 페널티.
    """

    def __init__(
        self,
        position: PositionTracker,
        price_feed: dict[str, float],
    ) -> None:
        self._position = position
        self._prices = price_feed
        self._virtual_orders: list[dict] = []

    def update_price(self, market: str, price: float) -> None:
        self._prices[market] = price

    async def buy_market_order(
        self, market: str, amount_krw: float
    ) -> dict[str, Any] | None:
        base = self._prices.get(market, 0.0)
        if base <= 0:
            return None
        slip = float(get_param("slippage_pct", 0.0005))
        fill_price = base * (1 + slip)
        volume = amount_krw / fill_price
        symbol = symbol_from_ticker(market)
        await self._position.apply_fill(symbol, "BID", fill_price, volume)
        logger.info(
            "DRY_RUN 가상 매수 [%s] price=%.0f vol=%.8f",
            market,
            fill_price,
            volume,
        )
        return {
            "uuid": f"dry-{uuid.uuid4()}",
            "market": market,
            "side": "bid",
            "price": fill_price,
            "volume": volume,
            "dry_run": True,
        }

    async def sell_market_order(
        self, market: str, volume: float
    ) -> dict[str, Any] | None:
        base = self._prices.get(market, 0.0)
        if base <= 0:
            return None
        slip = float(get_param("slippage_pct", 0.0005))
        fill_price = base * (1 - slip)
        symbol = symbol_from_ticker(market)
        await self._position.apply_fill(symbol, "ASK", fill_price, volume)
        logger.info(
            "DRY_RUN 가상 매도 [%s] price=%.0f vol=%.8f",
            market,
            fill_price,
            volume,
        )
        return {
            "uuid": f"dry-{uuid.uuid4()}",
            "market": market,
            "side": "ask",
            "price": fill_price,
            "volume": volume,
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

    async def handle_signal(self, signal: SignalEvent) -> None:
        """SignalEvent 소비 — 주문 집행."""
        if signal.action == SignalAction.HOLD:
            return

        if is_shutting_down():
            logger.info("SHUTDOWN — 시그널 무시 [%s]", signal.market)
            return

        if not await self._guard.can_trade():
            logger.warning("CircuitBreaker — 주문 차단 [%s]", signal.market)
            return

        if not await self._fsm.can_submit(signal.market):
            logger.info("FSM — 중복 주문 차단 [%s]", signal.market)
            return

        if self._allowed_markets_provider is not None:
            allowed = self._allowed_markets_provider()
            if allowed and signal.market not in allowed:
                logger.debug("허용 종목 외 시그널 차단 [%s]", signal.market)
                return

        min_krw = float(get_param("min_order_krw", 5000))
        order_krw = float(get_param("order_krw", 100_000))

        if signal.action == SignalAction.BUY:
            if is_shutting_down():
                return
            await self._execute_buy(signal.market, order_krw, min_krw)
        elif signal.action == SignalAction.SELL:
            await self._execute_sell(signal.market)

    async def _execute_buy(
        self, market: str, amount_krw: float, min_krw: float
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

        if result:
            await self._fsm.transition(market, OrderState.FILLED)
            await self._guard.record_order_success()
            await self._bus.publish(
                EventType.ORDER,
                OrderEvent(
                    market=market,
                    side=OrderSide.BID,
                    state=OrderState.FILLED,
                    price=guarded_price,
                    volume=float(result.get("volume", 0) or 0),
                    amount_krw=amount_krw,
                    order_uuid=str(result.get("uuid", "")),
                    message="매수 체결",
                ),
            )
            await self._logger.log_trade(
                {
                    "market": market,
                    "side": "BID",
                    "price": guarded_price,
                    "volume": result.get("volume"),
                    "amount_krw": amount_krw,
                    "mode": TRADING_MODE.value,
                }
            )
            await self._logger.log_latency("EGRESS", market, egress_ns)
        else:
            await self._fsm.transition(market, OrderState.CANCELED)
            await self._guard.record_order_error()

    async def _execute_sell(self, market: str) -> None:
        symbol = symbol_from_ticker(market)
        pos = await self._position.get_position(symbol)
        if pos.volume <= 0:
            return

        await self._fsm.transition(market, OrderState.PENDING_SUBMIT)
        self._latency.mark_egress_start(market)

        result = await self._exchange.sell_market_order(market, pos.volume)
        egress_ns = self._latency.mark_egress(market)

        if result:
            await self._fsm.transition(market, OrderState.FILLED)
            await self._guard.record_order_success()
            price = float(result.get("price", self._prices.get(market, 0)))
            await self._bus.publish(
                EventType.ORDER,
                OrderEvent(
                    market=market,
                    side=OrderSide.ASK,
                    state=OrderState.FILLED,
                    price=price,
                    volume=pos.volume,
                    amount_krw=price * pos.volume,
                    order_uuid=str(result.get("uuid", "")),
                    message="매도 체결",
                ),
            )
            await self._logger.log_trade(
                {
                    "market": market,
                    "side": "ASK",
                    "price": price,
                    "volume": pos.volume,
                    "mode": TRADING_MODE.value,
                }
            )
            await self._logger.log_latency("EGRESS", market, egress_ns)
            remain = await self._position.get_position(symbol)
            if remain.volume <= 0 and self._on_market_flattened is not None:
                await self._on_market_flattened(market)
        else:
            await self._fsm.transition(market, OrderState.CANCELED)
            await self._guard.record_order_error()

    async def cancel_all_open_orders(self) -> int:
        """Graceful shutdown — 미체결 전량 취소."""
        count = await self._exchange.cancel_all_open_orders()
        logger.info("미체결 주문 %d건 취소", count)
        return count

    async def liquidate_all_positions(self) -> None:
        """보유 코인 전량 시장가 매도."""
        positions = await self._position.get_all_positions()
        for symbol, pos in positions.items():
            if pos.volume <= 0:
                continue
            market = f"KRW-{symbol}"
            logger.info("청산 매도 [%s] volume=%.8f", market, pos.volume)
            await self._exchange.sell_market_order(market, pos.volume)
            if self._on_market_flattened is not None:
                await self._on_market_flattened(market)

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

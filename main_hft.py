"""
upbot_hft 최상위 오케스트레이터.

코루틴 조립·구동 및 SIGINT/SIGTERM 우아한 종료(Graceful Shutdown) 담당.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import signal
import sys
import time
from typing import Any

from config.environment import (
    TRADING_MODE,
    TradingMode,
    SystemStatus,
    set_system_status,
    validate_config,
)
from config.trading_params import get_param, watch_params
from src.agents.macro_agent import MacroAgent
from src.core.clock import LatencyKind, LatencyTracker
from src.core.event_bus import EventBus, EventType, OrderEvent, ResyncEvent
from src.data.candle_builder import CandleBuilder
from src.data.orderbook import OrderbookManager
from src.exchange.connection import WebSocketConnection
from src.exchange.executor import (
    MockExchange,
    OrderExecutor,
    create_exchange,
)
from src.exchange.listener import WebSocketListener
from src.infrastructure.async_logger import AsyncLogger
from src.infrastructure.throttled_notifier import ThrottledNotifier
from src.risk.guard import CircuitBreaker
from src.risk.position import PositionTracker
from src.strategies.tick_scalper import StrategyRunner, TickScalperStrategy

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("main_hft")


class HftOrchestrator:
    """
    HFT 프레임워크 오케스트레이터.

    DI로 모든 컴포넌트를 조립하고 백그라운드 태스크를 관리합니다.
    """

    def __init__(self) -> None:
        validate_config()

        self._bus = EventBus()
        self._price_feed: dict[str, float] = {}
        self._tasks: list[asyncio.Task[Any]] = []
        self._shutdown_event = asyncio.Event()

        # Guard 콜백용 CircuitBreaker (latency tracker보다 먼저 placeholder)
        self._guard: CircuitBreaker | None = None

        async def on_latency_breach(kind: LatencyKind, streak: int) -> None:
            if self._guard:
                await self._guard.record_latency_breach(kind, streak)

        self._latency = LatencyTracker(
            ingress_threshold_ms=float(get_param("ingress_ms", 100)),
            egress_threshold_ms=float(get_param("egress_ms", 200)),
            streak_limit=int(get_param("latency_streak", 3)),
            on_breach=on_latency_breach,
        )

        self._position = PositionTracker()
        self._guard = CircuitBreaker(self._position)
        self._async_logger = AsyncLogger()

        self._exchange = create_exchange(
            self._position,
            self._price_feed,
            {},
        )
        self._mock_exchange = (
            self._exchange if isinstance(self._exchange, MockExchange) else None
        )

        self._executor = OrderExecutor(
            bus=self._bus,
            exchange=self._exchange,
            position=self._position,
            guard=self._guard,
            latency=self._latency,
            async_logger=self._async_logger,
            price_feed=self._price_feed,
        )

        self._orderbook_mgr = OrderbookManager(
            self._bus,
            mock_exchange=self._mock_exchange,
            price_feed=self._price_feed,
        )
        self._candle_builder = CandleBuilder(self._bus, self._latency)
        self._strategy = TickScalperStrategy(self._latency)
        self._strategy_runner = StrategyRunner(self._bus, self._strategy)
        self._macro_agent = MacroAgent(self._bus, self._latency)
        self._notifier = ThrottledNotifier(
            self._position, self._latency, self._price_feed
        )

        self._listener = WebSocketListener(
            self._bus,
            self._latency,
            on_resync=self._on_resync,
        )
        markets = list(get_param("markets", ["KRW-BTC"]))
        self._ws = WebSocketConnection(
            markets=markets,
            on_message=self._listener.handle_raw_message,
            on_reconnect=self._on_ws_reconnect,
        )

    async def _on_resync(self, event: ResyncEvent) -> None:
        """sequential_id 불일치 — WS 재구독."""
        await self._orderbook_mgr.on_resync(event)
        self._listener.reset_sequence(event.market)
        if not self._ws.is_mock:
            await self._ws.resubscribe()

    async def _on_ws_reconnect(self) -> None:
        logger.info("WebSocket 재연결 완료")

    def _track_task(self, coro: Any, name: str) -> asyncio.Task[Any]:
        """태스크 생성 + done_callback으로 예외 감지."""
        task = asyncio.create_task(coro, name=name)
        task.add_done_callback(lambda t: self._task_done(t, name))
        self._tasks.append(task)
        return task

    def _task_done(self, task: asyncio.Task[Any], name: str) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc:
            logger.critical("태스크 [%s] 치명적 예외: %s", name, exc)
            asyncio.create_task(self.graceful_shutdown())

    async def _mock_feed_loop(self) -> None:
        """
        MOCK 모드 가상 tick/trade/ticker 생성.

        호가창·체결량 시뮬레이션으로 MockExchange 매칭 테스트.
        """
        markets = list(get_param("markets", ["KRW-BTC"]))
        price = 100_000_000.0
        seq = int(time.time() * 1000) * 10000

        while not self._shutdown_event.is_set():
            for market in markets:
                ts = int(time.time() * 1000)
                drift = random.uniform(-500_000, 500_000)
                price = max(1_000_000, price + drift)
                self._price_feed[market] = price

                seq += 1
                trade_msg = json.dumps({
                    "type": "trade",
                    "code": market,
                    "trade_price": price,
                    "trade_volume": random.uniform(0.0001, 0.01),
                    "ask_bid": random.choice(["BID", "ASK"]),
                    "trade_timestamp": ts,
                    "timestamp": ts,
                    "sequential_id": seq,
                    "best_ask_price": price + 1000,
                    "best_ask_size": random.uniform(0.1, 2.0),
                    "best_bid_price": price - 1000,
                    "best_bid_size": random.uniform(0.1, 2.0),
                    "stream_type": "REALTIME",
                })
                ticker_msg = json.dumps({
                    "type": "ticker",
                    "code": market,
                    "trade_price": price,
                    "best_ask_price": price + 1000,
                    "best_ask_size": random.uniform(0.1, 2.0),
                    "best_bid_price": price - 1000,
                    "best_bid_size": random.uniform(0.1, 2.0),
                    "timestamp": ts,
                })
                await self._ws.inject_mock_message(trade_msg)
                await self._ws.inject_mock_message(ticker_msg)

            await asyncio.sleep(0.05)

    async def _order_event_consumer(self, queue: asyncio.Queue) -> None:
        while True:
            event = await queue.get()
            if isinstance(event, OrderEvent):
                self._notifier.record_trade()
            queue.task_done()

    async def _daily_loss_check_loop(self) -> None:
        while not self._shutdown_event.is_set():
            await asyncio.sleep(10)
            if self._guard:
                await self._guard.check_daily_loss(self._price_feed)

    async def graceful_shutdown(self) -> None:
        """
        Graceful Shutdown 시퀀스:
        1. STATUS_SHUTTING_DOWN
        2. 미체결 전량 취소
        3. 보유 포지션 전량 시장가 매도
        4. KRW 스냅샷 저장
        5. 태스크 cancel + WS close
        """
        if self._shutdown_event.is_set():
            return
        self._shutdown_event.set()
        set_system_status(SystemStatus.STATUS_SHUTTING_DOWN)
        logger.info("=== Graceful Shutdown 시작 ===")

        try:
            await self._executor.cancel_all_open_orders()
            await self._executor.liquidate_all_positions()
            snap = await self._position.snapshot_dict()
            await self._async_logger.log_balance_snapshot(
                krw=snap["krw"],
                positions={
                    k: v["volume"] for k, v in snap["positions"].items()
                },
                reason="graceful_shutdown",
            )
            logger.info("최종 KRW 스냅샷: %.0f", snap["krw"])
        except Exception:
            logger.exception("Shutdown 청산 중 예외")

        await self._ws.close()
        for task in self._tasks:
            if not task.done():
                task.cancel()
        try:
            await asyncio.wait_for(
                asyncio.gather(*self._tasks, return_exceptions=True),
                timeout=5.0,
            )
        except asyncio.TimeoutError:
            logger.warning("Graceful Shutdown — 일부 태스크 5s 타임아웃")
        await self._async_logger.stop()
        logger.info("=== Graceful Shutdown 완료 ===")

    async def run(self) -> None:
        """메인 실행."""
        await self._async_logger.start()
        await self._position.initialize()

        markets = list(get_param("markets", ["KRW-BTC"]))
        await self._executor.load_tick_sizes(markets)

        # EventBus 구독 Queue
        trade_q = self._bus.subscribe(EventType.TRADE)
        ticker_q = self._bus.subscribe(EventType.TICKER)
        candle_q = self._bus.subscribe(EventType.CANDLE)
        macro_q = self._bus.subscribe(EventType.MACRO_SCORE)
        signal_q = self._bus.subscribe(EventType.SIGNAL)
        order_q = self._bus.subscribe(EventType.ORDER)

        # Consumer 태스크
        self._track_task(
            self._orderbook_mgr.run_trade_consumer(trade_q),
            "orderbook_trade",
        )
        self._track_task(
            self._orderbook_mgr.run_ticker_consumer(ticker_q),
            "orderbook_ticker",
        )
        self._track_task(
            self._candle_builder.run_trade_consumer(
                self._bus.subscribe(EventType.TRADE)
            ),
            "candle_trade",
        )
        self._track_task(
            self._candle_builder.run_ticker_consumer(
                self._bus.subscribe(EventType.TICKER)
            ),
            "candle_ticker",
        )
        self._track_task(self._candle_builder.flush_loop(), "candle_flush")
        self._track_task(
            self._strategy_runner.run_candle_consumer(candle_q),
            "strategy",
        )
        # macro score를 strategy에도 전달
        self._track_task(
            self._strategy_runner.run_candle_consumer(macro_q),
            "strategy_macro",
        )
        self._track_task(
            self._executor.run_consumer(signal_q),
            "executor",
        )
        self._track_task(
            self._order_event_consumer(order_q),
            "order_events",
        )
        self._track_task(self._position.reconcile_loop(), "reconcile")
        self._track_task(watch_params(), "params_watch")
        self._track_task(self._macro_agent.run_loop(), "macro_agent")
        self._track_task(self._notifier.run_loop(), "notifier")
        self._track_task(self._daily_loss_check_loop(), "daily_loss")

        if TRADING_MODE == TradingMode.MOCK:
            self._track_task(self._mock_feed_loop(), "mock_feed")
        else:
            self._track_task(self._ws.run_forever(), "websocket")

        set_system_status(SystemStatus.RUNNING)
        logger.info("upbot_hft 시작 — mode=%s markets=%s", TRADING_MODE.value, markets)

        await self._shutdown_event.wait()


def _install_signal_handlers(loop: asyncio.AbstractEventLoop, orchestrator: HftOrchestrator) -> None:
    """SIGINT/SIGTERM 핸들러 설치."""

    def _handler(sig: signal.Signals) -> None:
        logger.info("시그널 수신: %s", sig.name)
        loop.create_task(orchestrator.graceful_shutdown())

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _handler, sig)
        except NotImplementedError:
            # Windows: add_signal_handler 미지원
            signal.signal(sig, lambda s, f: loop.call_soon_threadsafe(
                lambda: loop.create_task(orchestrator.graceful_shutdown())
            ))


async def main() -> None:
    orchestrator = HftOrchestrator()
    loop = asyncio.get_running_loop()
    _install_signal_handlers(loop, orchestrator)

    try:
        await orchestrator.run()
    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt — Graceful Shutdown")
        await orchestrator.graceful_shutdown()
    except Exception:
        logger.exception("메인 루프 예외")
        await orchestrator.graceful_shutdown()
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())

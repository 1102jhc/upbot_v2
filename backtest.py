"""
틱 리플레이어(Tick Replayer) 기반 초고속 동시성 패리티 백테스터.

과거 체결 틱을 EventBus에 비동기 스트리밍하여
실전 WebSocket 환경과 동일한 락·FSM·SSOT 경로를 검증합니다.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import random
import sys
import time
from pathlib import Path
from typing import Any

from config.environment import TRADING_MODE, TradingMode, set_system_status, SystemStatus
from config.trading_params import get_param
from src.core.clock import LatencyTracker
from src.core.event_bus import EventBus, EventType
from src.data.candle_builder import CandleBuilder
from src.data.orderbook import OrderbookManager
from src.exchange.connection import WebSocketConnection
from src.exchange.executor import MockExchange, OrderExecutor, create_exchange
from src.exchange.listener import WebSocketListener
from src.infrastructure.async_logger import AsyncLogger
from src.risk.guard import CircuitBreaker
from src.risk.position import PositionTracker
from src.strategies.tick_scalper import StrategyRunner, TickScalperStrategy

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("backtest")


class TickReplayer:
    """
    JSON/CSV 틱 파일 → WebSocketListener 경유 EventBus 주입.

    실전과 동일 파이프라인으로 동시성 패리티를 보장합니다.
    """

    def __init__(
        self,
        ticks_path: Path,
        speed: float = 1.0,
    ) -> None:
        self._path = ticks_path
        self._speed = speed  # 1.0 = real-time, 0 = max speed

    def _load_ticks(self) -> list[dict[str, Any]]:
        raw = self._path.read_text(encoding="utf-8")
        data = json.loads(raw)
        if isinstance(data, list):
            return data
        return data.get("ticks", [])

    async def replay(self, listener: WebSocketListener, ws: WebSocketConnection) -> None:
        ticks = self._load_ticks()
        logger.info("틱 %d건 리플레이 시작", len(ticks))
        prev_ts: int | None = None

        for tick in ticks:
            msg_type = tick.get("type", "trade")
            payload = json.dumps(tick)
            await ws.inject_mock_message(payload)

            ts = int(tick.get("trade_timestamp", tick.get("timestamp", 0)))
            if self._speed > 0 and prev_ts is not None and ts > prev_ts:
                delay = (ts - prev_ts) / 1000.0 / self._speed
                await asyncio.sleep(min(delay, 0.1))
            prev_ts = ts

        logger.info("틱 리플레이 완료")


def generate_sample_ticks(path: Path, count: int = 200) -> None:
    """샘플 틱 JSON 생성 (테스트용)."""
    price = 100_000_000.0
    seq = int(time.time() * 1000) * 10000
    ticks: list[dict] = []
    base_ts = int(time.time() * 1000)

    for i in range(count):
        ts = base_ts + i * 50
        drift = random.uniform(-200_000, 200_000)
        price = max(1_000_000, price + drift)
        seq += 1
        ticks.append({
            "type": "trade",
            "code": "KRW-BTC",
            "trade_price": price,
            "trade_volume": random.uniform(0.0001, 0.01),
            "ask_bid": "BID",
            "trade_timestamp": ts,
            "timestamp": ts,
            "sequential_id": seq,
            "best_ask_price": price + 1000,
            "best_ask_size": random.uniform(0.5, 3.0),
            "best_bid_price": price - 1000,
            "best_bid_size": random.uniform(0.5, 3.0),
            "stream_type": "REALTIME",
        })
        ticks.append({
            "type": "ticker",
            "code": "KRW-BTC",
            "trade_price": price,
            "best_ask_price": price + 1000,
            "best_ask_size": random.uniform(0.5, 3.0),
            "best_bid_price": price - 1000,
            "best_bid_size": random.uniform(0.5, 3.0),
            "timestamp": ts,
        })

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(ticks, indent=2), encoding="utf-8")
    logger.info("샘플 틱 생성: %s (%d records)", path, len(ticks))


async def run_backtest(ticks_path: Path, speed: float) -> None:
    """백테스트 메인 — MOCK 모드 + TickReplayer."""
    if TRADING_MODE != TradingMode.MOCK:
        logger.warning("백테스트는 MOCK 모드 권장 — 현재: %s", TRADING_MODE.value)

    bus = EventBus()
    price_feed: dict[str, float] = {}
    latency = LatencyTracker()
    position = PositionTracker()
    await position.initialize()
    guard = CircuitBreaker(position)
    async_logger = AsyncLogger()
    await async_logger.start()

    exchange = create_exchange(position, price_feed, {})
    assert isinstance(exchange, MockExchange)
    mock_exchange = exchange

    executor = OrderExecutor(
        bus=bus,
        exchange=exchange,
        position=position,
        guard=guard,
        latency=latency,
        async_logger=async_logger,
        price_feed=price_feed,
    )

    orderbook = OrderbookManager(bus, mock_exchange, price_feed)
    candle_builder = CandleBuilder(bus, latency)
    strategy = TickScalperStrategy(latency)
    strategy_runner = StrategyRunner(bus, strategy)

    listener = WebSocketListener(bus, latency)
    ws = WebSocketConnection(on_message=listener.handle_raw_message)

    # Consumer 태스크 (실전과 동일 wiring)
    tasks = [
        asyncio.create_task(orderbook.run_trade_consumer(bus.subscribe(EventType.TRADE))),
        asyncio.create_task(orderbook.run_ticker_consumer(bus.subscribe(EventType.TICKER))),
        asyncio.create_task(candle_builder.run_trade_consumer(bus.subscribe(EventType.TRADE))),
        asyncio.create_task(candle_builder.run_ticker_consumer(bus.subscribe(EventType.TICKER))),
        asyncio.create_task(candle_builder.flush_loop()),
        asyncio.create_task(strategy_runner.run_candle_consumer(bus.subscribe(EventType.CANDLE))),
        asyncio.create_task(executor.run_consumer(bus.subscribe(EventType.SIGNAL))),
    ]

    set_system_status(SystemStatus.RUNNING)
    replayer = TickReplayer(ticks_path, speed=speed)
    await replayer.replay(listener, ws)

    # 봉 flush 대기
    await asyncio.sleep(2)

    snap = await position.snapshot_dict()
    from src.core.clock import LatencyKind

    logger.info("백테스트 완료 — KRW=%.0f positions=%s", snap["krw"], snap["positions"])
    logger.info(
        "Latency avg(ms) I/P/E: %.2f / %.2f / %.2f",
        latency.avg_latency_ms(LatencyKind.INGRESS),
        latency.avg_latency_ms(LatencyKind.PROCESSING),
        latency.avg_latency_ms(LatencyKind.EGRESS),
    )

    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await async_logger.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="upbot_hft Tick Replayer Backtester")
    parser.add_argument(
        "--ticks",
        default="data/ticks_krw_btc.json",
        help="틱 JSON 파일 경로",
    )
    parser.add_argument(
        "--speed",
        type=float,
        default=0.0,
        help="리플레이 속도 (0=최대속도)",
    )
    parser.add_argument(
        "--generate-sample",
        action="store_true",
        help="샘플 틱 파일 생성",
    )
    args = parser.parse_args()
    path = Path(args.ticks)

    if args.generate_sample or not path.exists():
        generate_sample_ticks(path)

    asyncio.run(run_backtest(path, args.speed))


if __name__ == "__main__":
    main()

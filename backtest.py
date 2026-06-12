"""
틱 리플레이어(Tick Replayer) 기반 초고속 동시성 패리티 백테스터.

tick_scalper 폐기 이후 전략 백테스트는 중단됩니다.
샘플 틱 생성(--generate-sample)만 지원합니다.
실전 파이프라인 검증은 main_hft.py DRY_RUN을 사용하세요.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import random
import time
from pathlib import Path
from typing import Any

from src.exchange.connection import WebSocketConnection
from src.exchange.listener import WebSocketListener

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("backtest")

_BACKTEST_DISABLED_MSG = (
    "backtest.py: tick_scalper 폐기됨. "
    "실전 파이프라인 검증은 main_hft.py DRY_RUN을 사용하세요."
)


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
    """백테스트 메인 — tick_scalper 폐기로 실행 중단."""
    raise SystemExit(_BACKTEST_DISABLED_MSG)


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
        if args.generate_sample:
            return

    asyncio.run(run_backtest(path, args.speed))


if __name__ == "__main__":
    main()

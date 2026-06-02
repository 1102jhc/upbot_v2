"""
WebSocket 자동 재연결(지수 백오프) 및 Ping-Pong 관리.

MOCK 모드에서는 연결을 스킵하고 MockFeed 콜백으로 대체합니다.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import uuid
from dataclasses import dataclass, field
from typing import Awaitable, Callable

import websockets
from websockets.asyncio.client import ClientConnection

from config.environment import TRADING_MODE, TradingMode, UPBIT_WS_URL
from config.trading_params import get_param

logger = logging.getLogger(__name__)

MessageHandler = Callable[[bytes | str], Awaitable[None]]


@dataclass(slots=True)
class SubscriptionSpec:
    """동적 구독 스펙."""

    trade_codes: list[str] = field(default_factory=list)
    ticker_codes: list[str] = field(default_factory=list)
    orderbook_codes: list[str] = field(default_factory=list)
    use_default_format: bool = True

    def normalized(self) -> "SubscriptionSpec":
        """중복 제거 및 정렬된 구독 스펙을 반환."""
        return SubscriptionSpec(
            trade_codes=sorted(set(self.trade_codes)),
            ticker_codes=sorted(set(self.ticker_codes)),
            orderbook_codes=sorted(set(self.orderbook_codes)),
            use_default_format=self.use_default_format,
        )


class WebSocketConnection:
    """
    Upbit WebSocket 연결 관리자.

    - 지수 백오프 재연결 (base 1s, max 60s, jitter)
    - Ping/Pong (websockets 라이브러리 ping_interval)
    - MOCK: connect() 스킵
    """

    def __init__(
        self,
        markets: list[str] | None = None,
        on_message: MessageHandler | None = None,
        on_reconnect: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        initial_markets = markets or list(get_param("markets", ["KRW-BTC"]))
        self._subscription = SubscriptionSpec(trade_codes=initial_markets).normalized()
        self._on_message = on_message
        self._on_reconnect = on_reconnect
        self._ws: ClientConnection | None = None
        self._running = False
        self._attempt = 0
        self._base_delay = 1.0
        self._max_delay = 60.0

    def _build_subscribe_payload(self, spec: SubscriptionSpec | None = None) -> str:
        """업비트 WebSocket 구독 포맷 생성."""
        current = (spec or self._subscription).normalized()
        ticket = str(uuid.uuid4())
        payload: list[dict] = [{"ticket": ticket}]
        if current.trade_codes:
            payload.append({"type": "trade", "codes": current.trade_codes})
        if current.ticker_codes:
            payload.append({"type": "ticker", "codes": current.ticker_codes})
        if current.orderbook_codes:
            payload.append({"type": "orderbook", "codes": current.orderbook_codes})
        if current.use_default_format:
            payload.append({"format": "DEFAULT"})
        return json.dumps(payload)

    @property
    def is_mock(self) -> bool:
        return TRADING_MODE == TradingMode.MOCK

    async def connect(self) -> None:
        """WebSocket 연결 및 구독 메시지 전송."""
        if self.is_mock:
            logger.info("MOCK 모드 — WebSocket 연결 스킵")
            return

        self._ws = await websockets.connect(
            UPBIT_WS_URL,
            ping_interval=20,
            ping_timeout=10,
            close_timeout=5,
            max_size=2**22,
        )
        await self._ws.send(self._build_subscribe_payload())
        self._attempt = 0
        logger.info(
            "WebSocket 구독 완료 trade=%d ticker=%d orderbook=%d",
            len(self._subscription.trade_codes),
            len(self._subscription.ticker_codes),
            len(self._subscription.orderbook_codes),
        )

    async def close(self) -> None:
        """연결 종료."""
        self._running = False
        if self._ws:
            await self._ws.close()
            self._ws = None

    async def resubscribe(self) -> None:
        """재동기화 시 재구독."""
        await self.close()
        await self.connect()
        if self._on_reconnect:
            await self._on_reconnect()

    async def update_subscriptions(
        self,
        trade_codes: list[str],
        ticker_codes: list[str],
        orderbook_codes: list[str],
    ) -> None:
        """
        기존 세션을 유지한 채 동적 구독을 갱신합니다.

        서버가 증분 구독만 허용할 수 있으므로 전체 구독 스펙을 재전송합니다.
        """
        next_spec = SubscriptionSpec(
            trade_codes=trade_codes,
            ticker_codes=ticker_codes,
            orderbook_codes=orderbook_codes,
        ).normalized()

        if next_spec == self._subscription:
            return

        self._subscription = next_spec
        if self.is_mock or self._ws is None:
            return

        try:
            await self._ws.send(self._build_subscribe_payload(self._subscription))
            logger.info(
                "구독 갱신 trade=%d ticker=%d orderbook=%d",
                len(self._subscription.trade_codes),
                len(self._subscription.ticker_codes),
                len(self._subscription.orderbook_codes),
            )
        except Exception as exc:
            logger.warning("동적 구독 갱신 실패, 재구독 수행: %s", exc)
            await self.resubscribe()

    def _backoff_delay(self) -> float:
        """지수 백오프 + jitter."""
        delay = min(
            self._base_delay * (2 ** self._attempt),
            self._max_delay,
        )
        jitter = random.uniform(0, delay * 0.1)
        return delay + jitter

    async def run_forever(self) -> None:
        """
        메시지 수신 루프 — disconnect 시 백오프 재연결.

        MOCK 모드에서는 즉시 return (MockFeed가 대체).
        """
        if self.is_mock:
            self._running = True
            while self._running:
                await asyncio.sleep(0.1)
            return

        self._running = True
        while self._running:
            try:
                if self._ws is None:
                    await self.connect()

                assert self._ws is not None
                async for message in self._ws:
                    if self._on_message:
                        await self._on_message(message)
            except (
                websockets.ConnectionClosed,
                websockets.InvalidStatus,
                OSError,
            ) as exc:
                logger.warning("WebSocket 연결 끊김: %s — 재연결 시도", exc)
                self._ws = None
                self._attempt += 1
                delay = self._backoff_delay()
                logger.info("백오프 %.1fs 후 재연결 (attempt=%d)", delay, self._attempt)
                await asyncio.sleep(delay)
            except Exception:
                logger.exception("WebSocket run_forever 예외")
                self._ws = None
                self._attempt += 1
                await asyncio.sleep(self._backoff_delay())

    async def inject_mock_message(self, raw: str | bytes) -> None:
        """MOCK / 백테스트용 메시지 주입."""
        if self._on_message:
            await self._on_message(raw)

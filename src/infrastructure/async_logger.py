"""
디스크 IO 블로킹 방지를 위한 비동기 스레드 기반 로깅 및 SQLite 기록.

메인 이벤트 루프는 asyncio.Queue에 로그/DB 작업만 enqueue하고,
백그라운드 writer가 asyncio.to_thread로 실제 IO를 수행합니다.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
import time
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any

from config.environment import DATA_DIR


class LogRecordType(str, Enum):
    """비동기 로거 레코드 종류."""

    TEXT = "TEXT"
    TRADE = "TRADE"
    LATENCY = "LATENCY"
    BALANCE_SNAPSHOT = "BALANCE_SNAPSHOT"


@dataclass(slots=True)
class AsyncLogRecord:
    """비동기 로그 큐 레코드."""

    record_type: LogRecordType
    payload: dict[str, Any]
    timestamp_ns: int


class AsyncLogger:
    """
    비동기 로깅 + SQLite 영속화.

    테이블: trades, latency_samples, balance_snapshots
    """

    def __init__(
        self,
        db_path: str | None = None,
        log_path: str | None = None,
        queue_maxsize: int = 50_000,
    ) -> None:
        self._db_path = Path(db_path or f"{DATA_DIR}/upbot_hft.db")
        self._log_path = Path(log_path or f"{DATA_DIR}/upbot_hft.log")
        self._queue: asyncio.Queue[AsyncLogRecord | None] = asyncio.Queue(
            maxsize=queue_maxsize
        )
        self._task: asyncio.Task[None] | None = None
        self._logger = logging.getLogger("upbot_hft")

        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_path.parent.mkdir(parents=True, exist_ok=True)

    def _init_db_sync(self) -> None:
        """SQLite 스키마 초기화 (동기 — to_thread에서 호출)."""
        conn = sqlite3.connect(str(self._db_path))
        try:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS trades (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    market TEXT NOT NULL,
                    side TEXT NOT NULL,
                    price REAL,
                    volume REAL,
                    amount_krw REAL,
                    mode TEXT,
                    extra TEXT
                );
                CREATE TABLE IF NOT EXISTS latency_samples (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    kind TEXT NOT NULL,
                    market TEXT NOT NULL,
                    latency_ns INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS balance_snapshots (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    krw REAL NOT NULL,
                    positions TEXT NOT NULL,
                    reason TEXT
                );
            """)
            conn.commit()
        finally:
            conn.close()

    def _write_record_sync(self, record: AsyncLogRecord) -> None:
        """단일 레코드를 SQLite + 파일에 기록 (동기)."""
        ts = record.timestamp_ns / 1e9
        conn = sqlite3.connect(str(self._db_path))
        try:
            if record.record_type == LogRecordType.TRADE:
                p = record.payload
                conn.execute(
                    "INSERT INTO trades (ts, market, side, price, volume, "
                    "amount_krw, mode, extra) VALUES (?,?,?,?,?,?,?,?)",
                    (
                        ts,
                        p.get("market", ""),
                        p.get("side", ""),
                        p.get("price"),
                        p.get("volume"),
                        p.get("amount_krw"),
                        p.get("mode", ""),
                        json.dumps(p.get("extra", {}), ensure_ascii=False),
                    ),
                )
            elif record.record_type == LogRecordType.LATENCY:
                p = record.payload
                conn.execute(
                    "INSERT INTO latency_samples (ts, kind, market, latency_ns) "
                    "VALUES (?,?,?,?)",
                    (ts, p["kind"], p["market"], p["latency_ns"]),
                )
            elif record.record_type == LogRecordType.BALANCE_SNAPSHOT:
                p = record.payload
                conn.execute(
                    "INSERT INTO balance_snapshots (ts, krw, positions, reason) "
                    "VALUES (?,?,?,?)",
                    (
                        ts,
                        p["krw"],
                        json.dumps(p["positions"], ensure_ascii=False),
                        p.get("reason", ""),
                    ),
                )
            conn.commit()
        finally:
            conn.close()

        # 텍스트 로그 append
        line = json.dumps(
            {
                "type": record.record_type.value,
                "ts": ts,
                **record.payload,
            },
            ensure_ascii=False,
        )
        with self._log_path.open("a", encoding="utf-8") as f:
            f.write(line + "\n")

    async def start(self) -> None:
        """백그라운드 writer 태스크 시작."""
        await asyncio.to_thread(self._init_db_sync)
        self._task = asyncio.create_task(self._writer_loop(), name="async_logger")

    async def stop(self) -> None:
        """writer 종료 — sentinel None enqueue."""
        await self._queue.put(None)
        if self._task:
            await self._task

    async def _writer_loop(self) -> None:
        """Queue에서 레코드를 꺼내 to_thread로 디스크 기록."""
        while True:
            record = await self._queue.get()
            if record is None:
                break
            try:
                await asyncio.to_thread(self._write_record_sync, record)
            except Exception:
                self._logger.exception("AsyncLogger 디스크 기록 실패")
            finally:
                self._queue.task_done()

    async def log_text(self, message: str, level: str = "INFO") -> None:
        """일반 텍스트 로그 enqueue."""
        getattr(self._logger, level.lower(), self._logger.info)(message)
        await self._enqueue(
            LogRecordType.TEXT,
            {"message": message, "level": level},
        )

    async def log_trade(self, payload: dict[str, Any]) -> None:
        """체결/주문 로그 enqueue."""
        await self._enqueue(LogRecordType.TRADE, payload)

    async def log_latency(
        self,
        kind: str,
        market: str,
        latency_ns: int,
    ) -> None:
        """레이턴시 샘플 enqueue."""
        await self._enqueue(
            LogRecordType.LATENCY,
            {"kind": kind, "market": market, "latency_ns": latency_ns},
        )

    async def log_balance_snapshot(
        self,
        krw: float,
        positions: dict[str, float],
        reason: str = "",
    ) -> None:
        """잔고 스냅샷 enqueue."""
        await self._enqueue(
            LogRecordType.BALANCE_SNAPSHOT,
            {"krw": krw, "positions": positions, "reason": reason},
        )

    async def _enqueue(
        self,
        record_type: LogRecordType,
        payload: dict[str, Any],
    ) -> None:
        """Queue에 레코드 enqueue — 가득 차면 drop."""
        record = AsyncLogRecord(
            record_type=record_type,
            payload=payload,
            timestamp_ns=time.perf_counter_ns(),
        )
        try:
            self._queue.put_nowait(record)
        except asyncio.QueueFull:
            self._logger.warning("AsyncLogger QueueFull — 레코드 drop")

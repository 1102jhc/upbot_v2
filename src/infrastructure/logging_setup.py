"""메인 루프 비차단 stdlib 로깅 — QueueHandler + QueueListener."""

from __future__ import annotations

import logging
import logging.handlers
import queue
import sys
from pathlib import Path

from config.environment import DATA_DIR

_listener: logging.handlers.QueueListener | None = None


def install_async_logging(
    level: int = logging.INFO,
    log_path: str | Path | None = None,
) -> logging.handlers.QueueListener:
    global _listener
    if _listener is not None:
        return _listener

    log_file = Path(log_path or f"{DATA_DIR}/upbot_hft.log")
    log_file.parent.mkdir(parents=True, exist_ok=True)

    log_queue: queue.Queue[logging.LogRecord] = queue.Queue(-1)
    queue_handler = logging.handlers.QueueHandler(log_queue)

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(queue_handler)
    root.setLevel(level)

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setFormatter(fmt)
    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(fmt)

    _listener = logging.handlers.QueueListener(
        log_queue,
        file_handler,
        stream_handler,
        respect_handler_level=True,
    )
    _listener.start()
    return _listener


def stop_async_logging() -> None:
    global _listener
    if _listener is not None:
        _listener.stop()
        _listener = None

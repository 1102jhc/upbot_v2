"""
보안 변수 및 TRADING_MODE 플래그를 관리하는 환경 설정 모듈.

MOCK / DRY_RUN / LIVE 3단계 샌드박스 모드를 엄격히 분리하며,
전역 시스템 상태(SystemStatus)를 단일 진입점으로 관리합니다.
"""

from __future__ import annotations

import os
import sys
from enum import Enum

from dotenv import load_dotenv

# 프로젝트 루트 기준 .env 로드
load_dotenv()


class TradingMode(str, Enum):
    """거래 모드 — MOCK(완전 가상), DRY_RUN(실시세+가상체결), LIVE(실전)."""

    MOCK = "MOCK"
    DRY_RUN = "DRY_RUN"
    LIVE = "LIVE"


class SystemStatus(str, Enum):
    """메인 루프 전역 상태 — 종료·차단 시그널 전파용."""

    RUNNING = "RUNNING"
    COOL_DOWN = "COOL_DOWN"
    STATUS_SHUTTING_DOWN = "STATUS_SHUTTING_DOWN"
    HALTED = "HALTED"


# --- API 인증 ---
UPBIT_ACCESS_KEY: str = os.getenv("UPBIT_ACCESS_KEY", "").strip()
UPBIT_SECRET_KEY: str = os.getenv("UPBIT_SECRET_KEY", "").strip()

# --- 거래 모드 ---
_raw_mode = os.getenv("TRADING_MODE", "MOCK").strip().upper()
try:
    TRADING_MODE: TradingMode = TradingMode(_raw_mode)
except ValueError:
    TRADING_MODE = TradingMode.MOCK

# --- 텔레그램 ---
TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID", "").strip()

# --- MOCK 초기 자본 ---
MOCK_INITIAL_KRW: float = float(os.getenv("MOCK_INITIAL_KRW", "10000000"))

# --- DRY_RUN 파이프라인 검증 (전략 우회 1회 매수 테스트) ---
FORCE_BUY_TEST: bool = os.getenv("FORCE_BUY_TEST", "").strip().lower() in (
    "1",
    "true",
    "yes",
)

# --- WebSocket ---
UPBIT_WS_URL: str = "wss://api.upbit.com/websocket/v1"

# --- 데이터 디렉터리 ---
DATA_DIR: str = "data"

# --- 전역 시스템 상태 (오케스트레이터가 갱신) ---
_system_status: SystemStatus = SystemStatus.RUNNING


def get_system_status() -> SystemStatus:
    """현재 시스템 상태를 반환합니다."""
    return _system_status


def set_system_status(status: SystemStatus) -> None:
    """전역 시스템 상태를 원자적으로 갱신합니다."""
    global _system_status
    _system_status = status


def is_shutting_down() -> bool:
    """종료 시퀀스 진행 중인지 확인 — 새 매수 차단에 사용."""
    return _system_status in (
        SystemStatus.STATUS_SHUTTING_DOWN,
        SystemStatus.HALTED,
    )


def to_ticker(symbol: str) -> str:
    """
    코인 심볼(BTC)을 업비트 마켓 코드(KRW-BTC)로 변환합니다.

    Args:
        symbol: BTC 또는 KRW-BTC 형식

    Returns:
        KRW-BTC 형식 티커
    """
    symbol = symbol.upper().strip()
    if symbol.startswith("KRW-"):
        return symbol
    return f"KRW-{symbol}"


def symbol_from_ticker(ticker: str) -> str:
    """KRW-BTC → BTC 심볼 추출."""
    return ticker.split("-")[-1].upper()


def validate_config() -> None:
    """
    LIVE / DRY_RUN 모드에서 API 키 존재 여부를 검증합니다.
    실패 시 stderr 출력 후 프로세스 종료.
    """
    if TRADING_MODE not in TradingMode:
        print(f"[config] 잘못된 TRADING_MODE: {_raw_mode}", file=sys.stderr)
        sys.exit(1)

    if TRADING_MODE in (TradingMode.LIVE, TradingMode.DRY_RUN):
        if not UPBIT_ACCESS_KEY or not UPBIT_SECRET_KEY:
            print(
                "[config] LIVE/DRY_RUN 모드에서는 UPBIT_ACCESS_KEY, "
                "UPBIT_SECRET_KEY가 필요합니다.",
                file=sys.stderr,
            )
            sys.exit(1)


# 모듈 import 시 기본 검증
validate_config()

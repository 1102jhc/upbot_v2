"""
스캐너 튜닝 피드백: 적용 파라미터·active_targets·버스트 통계를 로그/텔레그램으로 출력.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Literal

from config.trading_params import get_param
from src.infrastructure.throttled_notifier import ThrottledNotifier

logger = logging.getLogger(__name__)

FeedbackReason = Literal["startup", "hot_reload", "periodic"]


@dataclass
class ScannerFeedbackContext:
    """오케스트레이터가 수집한 스캐너 런타임 스냅샷."""

    reason: FeedbackReason
    params: dict[str, Any]
    active_targets: list[str]
    holding_markets: set[str]
    all_markets_count: int
    bursts_since_last: int
    targets_added_since_last: int
    feedback_interval_sec: float
    param_diff: dict[str, tuple[Any, Any]] = field(default_factory=dict)


def _symbol_list(markets: list[str]) -> str:
    if not markets:
        return "(없음)"
    return ", ".join(m.replace("KRW-", "") for m in markets)


def format_message(ctx: ScannerFeedbackContext) -> str:
    """스캐너 튜닝 피드백 메시지 포맷."""
    window = float(ctx.params.get("scanner_window_sec", 5))
    mult = float(ctx.params.get("scanner_burst_multiplier", 5.0))
    abs_krw = float(ctx.params.get("scanner_abs_notional_krw", 50_000_000))
    max_targets = int(ctx.params.get("scanner_max_targets", 7))
    active_count = len(ctx.active_targets)
    selective_count = len(set(ctx.active_targets) | ctx.holding_markets)

    lines = [
        f"[스캐너 튜닝] {ctx.reason}",
        (
            f"적용: window={window:g}s mult={mult:g} "
            f"abs={abs_krw:,.0f} max={max_targets}"
        ),
        f"active({active_count}/{max_targets}): {_symbol_list(ctx.active_targets)}",
    ]

    if ctx.holding_markets:
        holding = sorted(ctx.holding_markets)
        lines.append(f"holding: {_symbol_list(holding)}")
    else:
        lines.append("holding: (없음)")

    interval_label = int(ctx.feedback_interval_sec)
    lines.append(
        f"구간({interval_label}s): burst={ctx.bursts_since_last} "
        f"추가={ctx.targets_added_since_last}"
    )
    lines.append(
        f"구독: trade/ticker/ob={selective_count} scan=REST/{ctx.all_markets_count}"
    )

    if ctx.param_diff:
        diff_parts = []
        for key, (old, new) in ctx.param_diff.items():
            diff_parts.append(f"{key} {old} → {new}")
        lines.append("변경: " + "; ".join(diff_parts))

    return "\n".join(lines)


async def emit(ctx: ScannerFeedbackContext, notifier: ThrottledNotifier) -> None:
    """로그 + (조건부) 텔레그램 즉시 전송."""
    text = format_message(ctx)
    logger.info("%s", text)

    if not bool(get_param("scanner_feedback_telegram", False)):
        return

    send_telegram = True
    if ctx.reason == "hot_reload":
        send_telegram = bool(get_param("scanner_feedback_on_change", True))

    if send_telegram:
        await notifier.send_immediate(text)

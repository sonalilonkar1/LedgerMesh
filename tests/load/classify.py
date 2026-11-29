"""Helpers for judging what a failed request tells us (LM-035)."""

from __future__ import annotations


def connection_never_established(error: BaseException | None) -> bool:
    """True when a request failed while connecting, so it cannot have been delivered.

    A refused or timed-out connection means nothing reached the Coordinator. A
    connection that dropped after the request was sent proves nothing, so it does
    not count. The class names are checked because requests wraps the urllib3 error.
    """
    if error is None:
        return False
    text = repr(error)
    return "NewConnectionError" in text or "ConnectTimeout" in text


def think_time_range(text: str) -> tuple[float, float]:
    """``0.2-0.6`` -> (0.2, 0.6); a single number means a fixed wait."""
    low, _, high = text.partition("-")
    low_seconds = float(low)
    high_seconds = float(high) if high else low_seconds
    if low_seconds < 0 or high_seconds < low_seconds:
        raise ValueError(f"--think-time must be min-max with 0 <= min <= max, got {text!r}")
    return low_seconds, high_seconds

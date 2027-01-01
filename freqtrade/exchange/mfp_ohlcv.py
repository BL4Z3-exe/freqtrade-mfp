"""Conversion helpers for MyFundedPerps candle events."""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any


class MyFundedPerpsCandleError(ValueError):
    """Raised when an MFP candle cannot be represented as an OHLCV row."""


def candle_event_to_ohlcv(event: dict[str, Any]) -> list[float | int]:
    """Convert one MFP candle event to Freqtrade's [ms, O, H, L, C, V] row."""
    if event.get("type") not in (None, "candle"):
        raise MyFundedPerpsCandleError("Event is not an MFP candle.")

    timestamp = event.get("openTime")
    if isinstance(timestamp, bool) or not isinstance(timestamp, int) or timestamp < 0:
        raise MyFundedPerpsCandleError("Candle openTime must be Unix milliseconds.")

    values: list[float] = []
    for field in ("open", "high", "low", "close", "volume"):
        raw = event.get(field)
        if not isinstance(raw, (str, int, float)) or isinstance(raw, bool):
            raise MyFundedPerpsCandleError(f"Candle {field} is missing or invalid.")
        try:
            value = Decimal(str(raw))
        except (InvalidOperation, ValueError) as exc:
            raise MyFundedPerpsCandleError(f"Candle {field} is not numeric.") from exc
        if not value.is_finite():
            raise MyFundedPerpsCandleError(f"Candle {field} must be finite.")
        if field != "volume" and value <= 0:
            raise MyFundedPerpsCandleError(f"Candle {field} must be positive.")
        if field == "volume" and value < 0:
            raise MyFundedPerpsCandleError("Candle volume cannot be negative.")
        values.append(float(value))

    open_price, high, low, close, volume = values
    if high < max(open_price, close, low) or low > min(open_price, close, high):
        raise MyFundedPerpsCandleError("Candle OHLC values are inconsistent.")

    return [timestamp, open_price, high, low, close, volume]


def candle_events_to_ohlcv(
    events: list[dict[str, Any]],
    *,
    provider: str | None = None,
    symbol: str | None = None,
    interval: str | None = None,
    closed_only: bool = False,
) -> list[list[float | int]]:
    """Filter, validate, deduplicate and sort MFP candle events."""
    candles: dict[int, list[float | int]] = {}
    for event in events:
        if event.get("type") not in (None, "candle"):
            continue
        if provider is not None and event.get("provider") != provider:
            continue
        if symbol is not None and event.get("symbol") != symbol:
            continue
        if interval is not None and event.get("interval") != interval:
            continue
        if closed_only and event.get("isFinal") is not True:
            continue
        row = candle_event_to_ohlcv(event)
        # MFP candle updates replace the same bar; the last event wins.
        candles[int(row[0])] = row
    return [candles[key] for key in sorted(candles)]

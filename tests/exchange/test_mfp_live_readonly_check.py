from __future__ import annotations

import pytest

from scripts.mfp_live_readonly_check import _safe_position


def test_live_position_normalization() -> None:
    result = _safe_position(
        {
            "id": "pos-1",
            "market_id": "binance|BTCUSDT",
            "side": "long",
            "size": "0.01",
            "entry_price": "50000",
            "leverage": "5",
            "margin_mode": "cross",
            "status": "open",
            "unrealized_pnl": "2.5",
        }
    )
    assert result["side"] == "long"
    assert result["size"] == 0.01
    assert result["entry_price"] == 50000
    assert result["leverage"] == 5
    assert result["optional_fields_present"] == ["unrealized_pnl"]


@pytest.mark.parametrize("side", ["", "buy", "sell", "net"])
def test_live_position_rejects_unknown_side(side: str) -> None:
    position = {
        "id": "pos-1",
        "market_id": "binance|BTCUSDT",
        "side": side,
        "size": 0.01,
        "entry_price": 50000,
        "leverage": 5,
        "margin_mode": "cross",
        "status": "open",
    }
    with pytest.raises(ValueError, match="unsupported"):
        _safe_position(position)


def test_live_position_rejects_missing_canonical_fields() -> None:
    with pytest.raises(ValueError, match="missing fields"):
        _safe_position({"id": "pos-1"})


def test_live_position_rejects_zero_size() -> None:
    position = {
        "id": "pos-1",
        "market_id": "binance|BTCUSDT",
        "side": "short",
        "size": 0,
        "entry_price": 50000,
        "leverage": 5,
        "margin_mode": "isolated",
        "status": "open",
    }
    with pytest.raises(ValueError, match="finite and positive"):
        _safe_position(position)

from __future__ import annotations

import pytest

from scripts.mfp_sandbox_position_check import _verify_position_rows


def _position(**overrides):
    value = {
        "id": "position-1",
        "market_id": "binance|BTCUSDT",
        "side": "long",
        "size": "0.01",
        "entry_price": "65000",
        "leverage": "5",
        "margin_mode": "cross",
        "status": "open",
    }
    value.update(overrides)
    return value


def test_sandbox_position_verifier_reports_actual_side_size_and_mode():
    result = _verify_position_rows([_position()])
    assert result == [
        {
            "id": "position-1",
            "market_id": "binance|BTCUSDT",
            "side": "long",
            "size": 0.01,
            "entry_price": 65000.0,
            "leverage": 5.0,
            "margin_mode": "cross",
            "status": "open",
            "optional_fields_present": [],
        }
    ]


@pytest.mark.parametrize("side", ["LONG", "short"])
def test_sandbox_position_verifier_accepts_only_explicit_position_sides(side):
    assert _verify_position_rows([_position(side=side)])[0]["side"] == side.lower()


@pytest.mark.parametrize("size", ["0", "-0.1", "nan", "inf", "not-a-number"])
def test_sandbox_position_verifier_rejects_invalid_size(size):
    with pytest.raises(ValueError, match="invalid size"):
        _verify_position_rows([_position(size=size)])


def test_sandbox_position_verifier_rejects_missing_canonical_fields():
    position = _position()
    del position["side"]
    with pytest.raises(ValueError, match="missing canonical fields"):
        _verify_position_rows([position])


def test_sandbox_position_verifier_rejects_two_positions_for_same_market():
    with pytest.raises(ValueError, match="Duplicate open position"):
        _verify_position_rows(
            [
                _position(),
                _position(id="position-2", side="short"),
            ]
        )


def test_sandbox_position_verifier_requires_real_open_position_sample():
    with pytest.raises(ValueError, match="no open positions"):
        _verify_position_rows([])

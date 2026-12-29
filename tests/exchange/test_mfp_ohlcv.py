import pytest

from freqtrade.exchange.mfp_ohlcv import (
    MyFundedPerpsCandleError,
    candle_event_to_ohlcv,
    candle_events_to_ohlcv,
)


def candle(**overrides):
    event = {
        "type": "candle",
        "provider": "binance",
        "symbol": "BTCUSDT",
        "interval": "1m",
        "openTime": 1_700_000_000_000,
        "open": "100.0",
        "high": "105.0",
        "low": "99.0",
        "close": "103.0",
        "volume": "12.5",
        "isFinal": True,
    }
    event.update(overrides)
    return event


def test_mfp_candle_converts_to_freqtrade_ohlcv_row():
    assert candle_event_to_ohlcv(candle()) == [
        1_700_000_000_000,
        100.0,
        105.0,
        99.0,
        103.0,
        12.5,
    ]


@pytest.mark.parametrize(
    "overrides",
    [
        {"openTime": "1700000000000"},
        {"open": "NaN"},
        {"high": "98"},
        {"low": "104"},
        {"volume": "-1"},
        {"close": None},
    ],
)
def test_invalid_mfp_candle_is_rejected(overrides):
    with pytest.raises(MyFundedPerpsCandleError):
        candle_event_to_ohlcv(candle(**overrides))


def test_candle_events_filter_provider_symbol_and_interval():
    rows = candle_events_to_ohlcv(
        [
            candle(),
            candle(provider="bybit"),
            candle(symbol="ETHUSDT"),
            candle(interval="5m"),
        ],
        provider="binance",
        symbol="BTCUSDT",
        interval="1m",
    )
    assert len(rows) == 1


def test_candle_updates_replace_same_open_time_and_sort():
    first = candle()
    revised = candle(close="104", high="106")
    older = candle(openTime=1_699_999_999_000)
    rows = candle_events_to_ohlcv([first, older, revised])
    assert [row[0] for row in rows] == [1_699_999_999_000, 1_700_000_000_000]
    assert rows[-1][4] == 104.0


def test_closed_only_ignores_forming_candle():
    rows = candle_events_to_ohlcv(
        [candle(isFinal=False), candle(openTime=1_700_000_060_000, isFinal=True)],
        closed_only=True,
    )
    assert len(rows) == 1
    assert rows[0][0] == 1_700_000_060_000

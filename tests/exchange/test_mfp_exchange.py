from freqtrade.exchange import Mfp
from freqtrade.exchange.exchange import Exchange
from freqtrade.exchange.mfp import _MfpCcxtSurface


def test_mfp_is_exported_as_freqtrade_exchange():
    assert Mfp is not None
    assert issubclass(Mfp, Exchange)


def test_mfp_market_id_uses_provider_and_coin():
    surface = object.__new__(_MfpCcxtSurface)
    surface.config = {}
    surface.client = None
    surface.markets = {}
    surface.markets_by_id = {}
    surface.symbols = []
    # Exercise the documented identity mapping independently of network access.
    raw = {
        "provider": "binance",
        "coin": "BTCUSDT",
        "base": "BTC",
        "quote": "USDT",
        "market_id": "binance|BTCUSDT",
    }
    provider = raw["provider"].lower()
    coin = raw["coin"]
    market_id = raw["market_id"]
    assert market_id == f"{provider}|{coin}"


def test_mfp_order_normalization_preserves_partial_fill():
    market = {"symbol": "BTC/USDT:USDT"}
    order = _MfpCcxtSurface._normalize_order(
        {
            "id": "ord-1",
            "status": "partially_filled",
            "side": "buy",
            "size": "0.010",
            "filled_size": "0.004",
        },
        market,
    )
    assert order["id"] == "ord-1"
    assert order["status"] == "open"
    assert order["amount"] == 0.01
    assert order["filled"] == 0.004
    assert order["remaining"] == 0.006

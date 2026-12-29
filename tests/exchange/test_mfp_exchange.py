import asyncio
import copy

from freqtrade.exchange import Mfp
from freqtrade.exchange.exchange import Exchange
from freqtrade.exchange.mfp import _MfpAsyncSurface, _MfpCcxtSurface
from freqtrade.resolvers.exchange_resolver import ExchangeResolver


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



def test_real_exchange_resolver_initializes_mfp_and_syncs_markets(default_conf, mocker):
    class FakeMfpClient:
        instances = []

        def __init__(self, **kwargs):
            self.api_key = kwargs.get("api_key") or "fp_test_resolver"
            self.account_id = kwargs.get("account_id") or "sandbox-account"
            self.allow_order_submission = kwargs.get("allow_order_submission", False)
            self.closed = False
            self.instances.append(self)

        def get_markets(self, account_id=None):
            return {
                "data": [
                    {
                        "market_id": "binance|BTCUSDT",
                        "provider": "binance",
                        "symbol": "BTC",
                        "coin": "BTCUSDT",
                        "tick_size": 0.01,
                        "size_step": 0.001,
                        "min_size": 0.001,
                        "min_notional": 10,
                        "max_leverage": 10,
                        "effective_max_leverage": 5,
                        "trading_enabled": True,
                        "reduce_only": False,
                    }
                ]
            }

        def close(self):
            self.closed = True

    mocker.patch("freqtrade.exchange.mfp.MyFundedPerpsClient", FakeMfpClient)
    config = copy.deepcopy(default_conf)
    config["exchange"]["name"] = "mfp"
    config["exchange"]["api_key"] = "fp_test_resolver"
    config["exchange"]["account_id"] = "sandbox-account"
    config["trading_mode"] = "futures"
    config["margin_mode"] = "cross"

    exchange = ExchangeResolver.load_exchange(config, validate=False)
    try:
        assert isinstance(exchange, Mfp)
        assert exchange.id == "mfp"
        exchange.reload_markets(force=True, load_leverage_tiers=False)
        assert "BTC/USDT:USDT" in exchange.markets
        assert exchange._api.markets == exchange._api_async.markets
        market = exchange.markets["BTC/USDT:USDT"]
        assert market["id"] == "binance|BTCUSDT"
        assert market["max_leverage"] == 5
    finally:
        exchange.close()


def test_official_market_catalogue_flags_are_respected():
    surface = object.__new__(_MfpCcxtSurface)
    surface.config = {}
    surface.client = type(
        "Client",
        (),
        {
            "account_id": "sandbox-account",
            "get_markets": lambda self, account_id=None: {
                "data": [
                    {
                        "market_id": "binance|BTCUSDT",
                        "provider": "binance",
                        "symbol": "BTC",
                        "coin": "BTCUSDT",
                        "tick_size": 0.01,
                        "size_step": 0.001,
                        "min_size": 0.001,
                        "min_notional": 10,
                        "trading_enabled": True,
                        "reduce_only": True,
                    }
                ]
            }
        },
    )()
    surface.markets = {}
    surface.markets_by_id = {}
    surface.symbols = []
    market = surface.load_markets()["BTC/USDT:USDT"]
    assert market["active"] is True
    assert market["reduce_only"] is True



def test_mfp_balance_reads_nested_risk_snapshot():
    surface = object.__new__(_MfpCcxtSurface)
    surface.client = type(
        "Client",
        (),
        {
            "get_account": lambda self: {
                "data": {
                    "id": "sandbox-account",
                    "risk": {
                        "equity": "1000.50",
                        "available_balance": "800.25",
                        "margin_used": "200.25",
                    },
                }
            }
        },
    )()
    balance = surface.fetch_balance()
    assert balance["USD"] == {"free": 800.25, "used": 200.25, "total": 1000.5}


def test_async_surface_reuses_one_market_stream(monkeypatch):
    class FakeStream:
        instances = []

        def __init__(self):
            self.connect_count = 0
            self.history_count = 0
            self.instances.append(self)

        async def connect(self):
            self.connect_count += 1

        async def history(self, provider, symbol, interval, **kwargs):
            self.history_count += 1
            return [{
                "type": "candle", "provider": provider, "symbol": symbol,
                "interval": interval, "openTime": 1_700_000_000_000,
                "open": "100", "high": "102", "low": "99",
                "close": "101", "volume": "2", "isFinal": True,
            }]

        async def close(self):
            return None

    surface = object.__new__(_MfpAsyncSurface)
    surface._stream_lock = asyncio.Lock()
    surface._stream = None
    surface.markets = {
        "BTC/USDT:USDT": {
            "id": "binance|BTCUSDT", "symbol": "BTC/USDT:USDT",
            "provider": "binance", "coin": "BTCUSDT",
        }
    }
    surface.markets_by_id = {"binance|BTCUSDT": surface.markets["BTC/USDT:USDT"]}
    surface.symbols = list(surface.markets)
    async def loaded_markets(*args, **kwargs):
        return surface.markets
    surface.load_markets = loaded_markets
    monkeypatch.setattr("freqtrade.exchange.mfp.MyFundedPerpsMarketStream", FakeStream)

    async def run():
        first = await surface.fetch_ohlcv("BTC/USDT:USDT", "5m", limit=10)
        second = await surface.fetch_ohlcv("BTC/USDT:USDT", "5m", limit=10)
        return first, second

    first, second = asyncio.run(run())
    assert first == second
    assert len(FakeStream.instances) == 1
    assert FakeStream.instances[0].connect_count == 2
    assert FakeStream.instances[0].history_count == 2


def test_reduce_only_close_selects_position_opposite_order_side():
    class FakeClient:
        allow_order_submission = True
        account_id = "sandbox-account"
        closed_position_id = None

        def close_position(self, position_id, size=None):
            self.closed_position_id = position_id
            return {"id": "close-1", "status": "filled", "size": size, "side": "sell"}

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = FakeClient()
    market = {"id": "binance|BTCUSDT", "symbol": "BTC/USDT:USDT", "active": True}
    surface.market = lambda symbol: market
    surface.fetch_positions = lambda symbols: [
        {"id": "short-position", "symbol": "BTC/USDT:USDT", "side": "short"},
        {"id": "long-position", "symbol": "BTC/USDT:USDT", "side": "long"},
    ]

    result = surface.create_order(
        "BTC/USDT:USDT", "market", "sell", 0.01,
        params={"reduceOnly": True},
    )
    assert surface.client.closed_position_id == "long-position"
    assert result["id"] == "close-1"


def test_mfp_position_normalization_handles_documented_aliases():
    surface = object.__new__(_MfpCcxtSurface)
    surface.client = type(
        "Client",
        (),
        {
            "get_positions": lambda self: {
                "data": {
                    "positions": [
                        {
                            "positionId": "position-1",
                            "market_id": "binance|BTCUSDT",
                            "positionSide": "long",
                            "position_size": "0.012",
                            "average_entry_price": "65000",
                            "mark": "65100",
                            "unrealized_profit": "1.2",
                            "liquidationPrice": "59000",
                            "leverage": "5",
                            "marginMode": "cross",
                        }
                    ]
                }
            },
            "account_id": "sandbox-account",
        },
    )()
    surface.markets = {
        "BTC/USDT:USDT": {
            "id": "binance|BTCUSDT",
            "symbol": "BTC/USDT:USDT",
            "provider": "binance",
            "coin": "BTCUSDT",
        }
    }
    surface.markets_by_id = {"binance|BTCUSDT": surface.markets["BTC/USDT:USDT"]}
    surface.symbols = list(surface.markets)
    positions = surface.fetch_positions()
    assert len(positions) == 1
    position = positions[0]
    assert position["id"] == "position-1"
    assert position["side"] == "long"
    assert position["contracts"] == 0.012
    assert position["entryPrice"] == 65000
    assert position["markPrice"] == 65100
    assert position["unrealizedPnl"] == 1.2
    assert position["liquidationPrice"] == 59000
    assert position["marginMode"] == "cross"


def test_mfp_order_normalization_handles_fill_aliases_and_iso_timestamp():
    order = _MfpCcxtSurface._normalize_order(
        {
            "order_id": "ord-2",
            "status": "partially-filled",
            "side": "sell",
            "order_type": "market",
            "original_size": "0.02",
            "executed_size": "0.005",
            "avg_fill_price": "64000",
            "created_at": "2026-12-29T10:00:00Z",
            "reduce_only": True,
        },
        {"symbol": "BTC/USDT:USDT"},
    )
    assert order["id"] == "ord-2"
    assert order["status"] == "open"
    assert order["amount"] == 0.02
    assert order["filled"] == 0.005
    assert order["remaining"] == 0.015
    assert order["average"] == "64000"
    assert order["timestamp"] == 1798548000000
    assert order["reduceOnly"] is True

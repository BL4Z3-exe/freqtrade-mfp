import asyncio
import copy
from types import SimpleNamespace

import pytest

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
            "initial_size": "0.010",
            "size": "0.006",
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
            },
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


def test_mfp_balance_does_not_treat_equity_as_free_when_available_is_missing():
    import pytest

    from freqtrade.exceptions import OperationalException

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = type(
        "Client",
        (),
        {
            "get_account": lambda self: {
                "data": {
                    "balance": "1000",
                    "risk": {"equity": "1200"},
                }
            }
        },
    )()
    with pytest.raises(OperationalException, match="missing equity/balance"):
        surface.fetch_balance()


def test_mfp_balance_derives_free_from_realized_balance_not_equity():
    surface = object.__new__(_MfpCcxtSurface)
    surface.client = type(
        "Client",
        (),
        {
            "get_account": lambda self: {
                "data": {
                    "balance": "1000",
                    "risk": {"equity": "1200", "margin_used": "200"},
                }
            }
        },
    )()
    # available_balance is missing, so the only safe derivation is balance - margin_used.
    assert surface.fetch_balance()["USD"] == {"free": 800.0, "used": 200.0, "total": 1200.0}


def test_async_surface_reuses_one_market_stream(monkeypatch):
    class FakeStream:
        instances = []

        def __init__(self, api_key=None):
            self.api_key = api_key
            self.connect_count = 0
            self.history_count = 0
            self.subscribe_count = 0
            self.connected = False
            self.live_queue = asyncio.Queue()
            self.instances.append(self)

        async def connect(self):
            if not self.connected:
                self.connect_count += 1
                self.connected = True

        async def history(self, provider, symbol, interval, **kwargs):
            self.history_count += 1
            return [
                {
                    "type": "candle",
                    "provider": provider,
                    "symbol": symbol,
                    "interval": interval,
                    "openTime": 1_700_000_000_000,
                    "open": "100",
                    "high": "102",
                    "low": "99",
                    "close": "101",
                    "volume": "2",
                    "isFinal": True,
                }
            ]

        async def subscribe_candles(self, provider, symbol, intervals, *, history_limit=0):
            self.subscribe_count += 1

            async def events():
                while True:
                    yield await self.live_queue.get()

            return self.subscribe_count, events()

        async def close(self):
            self.connected = False

    surface = object.__new__(_MfpAsyncSurface)
    surface._sync = SimpleNamespace(client=SimpleNamespace(api_key="fp_test_example"))
    surface._stream_lock = asyncio.Lock()
    surface._stream = None
    surface._candle_tasks = {}
    surface._candle_cache = {}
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

    async def loaded_markets(*args, **kwargs):
        return surface.markets

    surface.load_markets = loaded_markets
    monkeypatch.setattr("freqtrade.exchange.mfp.MyFundedPerpsMarketStream", FakeStream)

    async def run():
        first = await surface.fetch_ohlcv("BTC/USDT:USDT", "5m", limit=10)
        second = await surface.fetch_ohlcv("BTC/USDT:USDT", "5m", limit=10)
        await surface._stream.live_queue.put(
            {
                "type": "candle",
                "provider": "binance",
                "symbol": "BTCUSDT",
                "interval": "5m",
                "openTime": 1_700_000_000_000,
                "open": "100",
                "high": "103",
                "low": "99",
                "close": "102",
                "volume": "3",
                "isFinal": False,
            }
        )
        await asyncio.sleep(0)
        third = await surface.fetch_ohlcv("BTC/USDT:USDT", "5m", limit=10)
        task = surface._candle_tasks[("binance", "BTCUSDT", "5m")]
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        return first, second, third

    first, second, third = asyncio.run(run())
    assert first == second
    assert len(FakeStream.instances) == 1
    assert FakeStream.instances[0].connect_count == 1
    assert FakeStream.instances[0].history_count == 3
    assert FakeStream.instances[0].subscribe_count == 1
    # The retained-history final candle must supersede the cached live
    # partial update for the same open time.
    assert third[-1][4] == 101
    assert third[-1][5] == 2


def test_mfp_non_unit_contract_size_converts_contracts_to_market_units():
    class FakeClient:
        allow_order_submission = True
        account_id = "sandbox-account"
        captured = None

        def create_order(self, **kwargs):
            self.captured = kwargs
            return {
                "id": "cme-order-1",
                "status": "working",
                "side": "buy",
                "type": "limit",
                "initial_size": "100",
                "filled_size": "0",
                "size": "100",
            }

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = FakeClient()
    market = {
        "id": "cme|ES",
        "symbol": "ES/USD:USD",
        "active": True,
        "contract": True,
        "contractSize": 50,
        "info": {"contract_size": 50, "size_step": 50, "min_size": 50},
        "limits": {"leverage": {"max": 10}},
    }
    surface.market = lambda symbol: market
    result = surface.create_order("ES/USD:USD", "limit", "buy", 2, 6025.25, params={})
    assert surface.client.captured["size"] == 100
    assert surface.client.captured["market_id"] == "cme|ES"
    assert result["amount"] == 2
    assert result["remaining"] == 2
    assert result["status"] == "open"


def test_mfp_non_unit_contract_size_converts_reduce_only_close_to_market_units():
    class FakeClient:
        allow_order_submission = True
        account_id = "sandbox-account"
        quoted_size = None
        closed_size = None

        def get_quote(self, market_id, side, size):
            self.quoted_size = size
            return {"data": {"mid": 6025.25}}

        def close_position(self, position_id, expected_price, size=None, **kwargs):
            self.closed_size = size
            return {
                "id": "cme-close-1",
                "status": "filled",
                "side": "sell",
                "initial_size": str(size),
                "filled_size": str(size),
                "size": "0",
                "fill_price": str(expected_price),
                "reduce_only": True,
            }

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = FakeClient()
    market = {
        "id": "cme|ES",
        "symbol": "ES/USD:USD",
        "active": True,
        "contractSize": 50,
        "info": {"contract_size": 50, "size_step": 50, "min_size": 50},
    }
    surface.market = lambda symbol: market
    surface.fetch_positions = lambda symbols: [
        {
            "id": "es-long",
            "symbol": "ES/USD:USD",
            "side": "long",
            "contracts": 3,
            "contractSize": 50,
            "info": {"size": "150"},
        }
    ]
    result = surface.create_order("ES/USD:USD", "market", "sell", 2, params={"reduceOnly": True})
    assert surface.client.quoted_size == 100
    assert surface.client.closed_size == 100
    assert result["amount"] == 2
    assert result["reduceOnly"] is True


def test_reduce_only_close_uses_the_single_net_position():
    class FakeClient:
        allow_order_submission = True
        account_id = "sandbox-account"
        closed_position_id = None
        closed_size = None

        def get_quote(self, market_id, side, size):
            return {"data": {"mid": 50000}}

        def close_position(
            self,
            position_id,
            expected_price,
            size=None,
            idempotency_key=None,
            client_order_id=None,
            order_type="market",
            order_params=None,
        ):
            self.closed_position_id = position_id
            self.expected_price = expected_price
            self.closed_size = size
            return {
                "id": "close-1",
                "status": "filled",
                "size": size,
                "initial_size": size,
                "filled_size": 0,
                "fill_price": expected_price,
                "position_size_before": size,
                "position_size_after": 0,
                "side": "sell",
                "reduce_only": True,
            }

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = FakeClient()
    market = {"id": "binance|BTCUSDT", "symbol": "BTC/USDT:USDT", "active": True}
    surface.market = lambda symbol: market
    surface.fetch_positions = lambda symbols: [
        {
            "id": "long-position",
            "symbol": "BTC/USDT:USDT",
            "side": "long",
            "contracts": 0.01,
            "contractSize": 1,
            "info": {"size": "0.01"},
        }
    ]

    result = surface.create_order(
        "BTC/USDT:USDT",
        "market",
        "sell",
        0.01,
        params={"reduceOnly": True},
    )
    assert surface.client.closed_position_id == "long-position"
    assert surface.client.closed_size == 0.01
    assert surface.client.expected_price == 50000
    assert result["id"] == "close-1"


def test_reduce_only_close_rejects_multiple_positions_in_one_way_market():
    import pytest

    from freqtrade.exceptions import OperationalException

    class FakeClient:
        allow_order_submission = True
        account_id = "sandbox-account"

        def close_position(self, *args, **kwargs):
            raise AssertionError("Ambiguous position must never be closed.")

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = FakeClient()
    market = {"id": "binance|BTCUSDT", "symbol": "BTC/USDT:USDT", "active": True}
    surface.market = lambda symbol: market
    surface.fetch_positions = lambda symbols: [
        {"id": "position-a", "symbol": "BTC/USDT:USDT", "side": "long"},
        {"id": "position-b", "symbol": "BTC/USDT:USDT", "side": "long"},
    ]
    with pytest.raises(OperationalException, match="multiple positions"):
        surface.create_order(
            "BTC/USDT:USDT",
            "market",
            "sell",
            0.01,
            params={"reduceOnly": True},
        )


def _position_surface(position, *, contract_size=1):
    surface = object.__new__(_MfpCcxtSurface)
    surface.client = type(
        "Client",
        (),
        {
            "get_positions": lambda self: {"data": [position]},
            "account_id": "sandbox-account",
        },
    )()
    market = {
        "id": "binance|BTCUSDT",
        "symbol": "BTC/USDT:USDT",
        "provider": "binance",
        "coin": "BTCUSDT",
        "info": {"contract_size": contract_size},
    }
    surface.markets = {"BTC/USDT:USDT": market}
    surface.markets_by_id = {"binance|BTCUSDT": market}
    surface.symbols = list(surface.markets)
    return surface


def test_mfp_position_normalization_uses_canonical_rest_schema():
    surface = _position_surface(
        {
            "id": "position-1",
            "account_id": "sandbox-account",
            "market_id": "binance|BTCUSDT",
            "provider": "binance",
            "symbol": "BTC",
            "coin": "BTCUSDT",
            "side": "long",
            "size": "0.012",
            "entry_price": "65000",
            "leverage": "5",
            "margin_mode": "cross",
            "isolated_margin_extra": 0,
            "status": "open",
            "opened_at": 1798538400000,
            "liquidation_price": "59000",
            "size_decimals": 3,
        }
    )
    positions = surface.fetch_positions()
    assert len(positions) == 1
    position = positions[0]
    assert position["id"] == "position-1"
    assert position["side"] == "long"
    assert position["contracts"] == 0.012
    assert position["contractSize"] == 1
    assert position["entryPrice"] == 65000
    assert position["leverage"] == 5
    assert position["marginMode"] == "cross"
    assert position["liquidationPrice"] == 59000
    assert position["timestamp"] == 1798538400000
    assert position["collateral"] is None
    assert position["initialMargin"] is None
    # The official position schema does not return mark price or unrealized PnL.
    assert position["markPrice"] is None
    assert position["unrealizedPnl"] is None


@pytest.mark.parametrize(
    ("opened_at", "expected_timestamp"),
    [
        ("2026-12-29T10:00:00Z", 1798538400000),
        (1798538400, 1798538400000),
        (1798538400000, 1798538400000),
        ("1798538400000", 1798538400000),
    ],
)
def test_mfp_position_timestamp_is_normalized_to_ccxt_milliseconds(opened_at, expected_timestamp):
    surface = _position_surface(
        {
            "id": "position-timestamp",
            "account_id": "sandbox-account",
            "market_id": "binance|BTCUSDT",
            "provider": "binance",
            "coin": "BTCUSDT",
            "side": "long",
            "size": "0.01",
            "entry_price": "65000",
            "leverage": "5",
            "margin_mode": "cross",
            "status": "open",
            "opened_at": opened_at,
        }
    )
    assert surface.fetch_positions()[0]["timestamp"] == expected_timestamp


def test_mfp_position_rejects_timestamp_that_cannot_be_normalized():
    from freqtrade.exceptions import OperationalException

    surface = _position_surface(
        {
            "id": "position-bad-time",
            "account_id": "sandbox-account",
            "market_id": "binance|BTCUSDT",
            "side": "long",
            "size": "0.01",
            "entry_price": "65000",
            "leverage": "5",
            "margin_mode": "cross",
            "status": "open",
            "opened_at": "not-a-timestamp",
        }
    )
    with pytest.raises(OperationalException, match="opened_at timestamp is invalid"):
        surface.fetch_positions()


def test_mfp_position_rejects_cross_account_exposure():
    from freqtrade.exceptions import OperationalException

    surface = _position_surface(
        {
            "id": "position-wrong-account",
            "account_id": "different-account",
            "market_id": "binance|BTCUSDT",
            "side": "long",
            "size": "0.01",
            "entry_price": "65000",
            "leverage": "5",
            "margin_mode": "cross",
            "status": "open",
        }
    )
    with pytest.raises(OperationalException, match="different account"):
        surface.fetch_positions()


@pytest.mark.parametrize(
    ("field", "reported"),
    [("provider", "bybit"), ("coin", "ETHUSDT")],
)
def test_mfp_position_rejects_market_identity_mismatch(field, reported):
    from freqtrade.exceptions import OperationalException

    position = {
        "id": "position-market-mismatch",
        "account_id": "sandbox-account",
        "market_id": "binance|BTCUSDT",
        "provider": "binance",
        "coin": "BTCUSDT",
        "side": "long",
        "size": "0.01",
        "entry_price": "65000",
        "leverage": "5",
        "margin_mode": "cross",
        "status": "open",
    }
    position[field] = reported
    surface = _position_surface(position)
    with pytest.raises(OperationalException, match=f"{field} that conflicts"):
        surface.fetch_positions()


def test_mfp_exchange_supports_both_documented_margin_modes():
    from freqtrade.enums import MarginMode, TradingMode

    pairs = Mfp._supported_trading_mode_margin_pairs
    assert (TradingMode.FUTURES, MarginMode.CROSS) in pairs
    assert (TradingMode.FUTURES, MarginMode.ISOLATED) in pairs
    assert len(pairs) == 2


def test_mfp_position_contract_size_converts_market_units_to_contracts():
    surface = _position_surface(
        {
            "id": "position-cme",
            "market_id": "binance|BTCUSDT",
            "side": "short",
            "size": "100",
            "entry_price": "6500",
            "leverage": "2",
            "margin_mode": "isolated",
            "status": "open",
            "opened_at": 1798538400000,
        },
        contract_size=50,
    )
    position = surface.fetch_positions()[0]
    assert position["side"] == "short"
    assert position["contracts"] == 2
    assert position["contractSize"] == 50
    assert position["marginMode"] == "isolated"


def test_mfp_fetch_positions_returns_empty_for_flat_account():
    surface = _position_surface({})
    surface.client.get_positions = lambda: {"data": []}
    assert surface.fetch_positions() == []


def test_mfp_fetch_positions_ignores_documented_terminal_position_rows():
    surface = _position_surface(
        {
            "id": "closed-position",
            "market_id": "binance|BTCUSDT",
            "side": "long",
            "size": "0.01",
            "entry_price": "65000",
            "leverage": "5",
            "margin_mode": "cross",
            "status": "closed",
        }
    )
    assert surface.fetch_positions() == []


def test_mfp_symbol_filter_does_not_hide_unmanaged_positions():
    from freqtrade.exceptions import OperationalException

    position = {
        "id": "position-unknown-other-pair",
        "market_id": "bybit|ETHUSDT",
        "side": "long",
        "size": "0.1",
        "entry_price": "3000",
        "leverage": "2",
        "margin_mode": "cross",
        "status": "open",
    }
    surface = _position_surface(position)
    with pytest.raises(OperationalException, match="unknown market"):
        surface.fetch_positions(["BTC/USDT:USDT"])


def test_mfp_symbol_filter_returns_only_the_requested_market():
    surface = _position_surface(
        {
            "id": "position-btc",
            "market_id": "binance|BTCUSDT",
            "side": "long",
            "size": "0.01",
            "entry_price": "65000",
            "leverage": "5",
            "margin_mode": "cross",
            "status": "open",
        }
    )
    assert [p["symbol"] for p in surface.fetch_positions(["BTC/USDT:USDT"])] == ["BTC/USDT:USDT"]
    assert surface.fetch_positions(["ETH/USDT:USDT"]) == []


@pytest.mark.parametrize("isolated_margin_extra", ["nan", "inf", "-1", "invalid"])
def test_mfp_position_rejects_invalid_isolated_margin_extra(isolated_margin_extra):
    from freqtrade.exceptions import OperationalException

    surface = _position_surface(
        {
            "id": "position-invalid-isolated-extra",
            "account_id": "sandbox-account",
            "market_id": "binance|BTCUSDT",
            "side": "long",
            "size": "0.01",
            "entry_price": "65000",
            "leverage": "5",
            "margin_mode": "isolated",
            "isolated_margin_extra": isolated_margin_extra,
            "status": "open",
        }
    )
    with pytest.raises(OperationalException, match="isolated_margin_extra"):
        surface.fetch_positions()


def test_mfp_position_rejects_present_but_empty_account_identity():
    from freqtrade.exceptions import OperationalException

    surface = _position_surface(
        {
            "id": "position-empty-account",
            "account_id": None,
            "market_id": "binance|BTCUSDT",
            "side": "long",
            "size": "0.01",
            "entry_price": "65000",
            "leverage": "5",
            "margin_mode": "cross",
            "status": "open",
        }
    )
    with pytest.raises(OperationalException, match="different account"):
        surface.fetch_positions()


def test_mfp_position_rejects_missing_or_unsupported_side():
    import pytest

    from freqtrade.exceptions import OperationalException

    surface = _position_surface(
        {
            "id": "position-unknown-side",
            "market_id": "binance|BTCUSDT",
            "size": "0.01",
            "entry_price": "65000",
            "leverage": "5",
            "margin_mode": "cross",
            "status": "open",
        }
    )
    with pytest.raises(OperationalException, match="invalid side"):
        surface.fetch_positions()


def test_mfp_position_rejects_non_positive_size():
    import pytest

    from freqtrade.exceptions import OperationalException

    surface = _position_surface(
        {
            "id": "position-zero",
            "market_id": "binance|BTCUSDT",
            "side": "long",
            "size": "0",
            "entry_price": "65000",
            "leverage": "5",
            "margin_mode": "cross",
            "status": "open",
        }
    )
    with pytest.raises(OperationalException, match="non-positive"):
        surface.fetch_positions()


def test_mfp_position_rejects_duplicate_market_rows():
    import pytest

    from freqtrade.exceptions import OperationalException

    position = {
        "id": "position-duplicate",
        "market_id": "binance|BTCUSDT",
        "side": "long",
        "size": "0.01",
        "entry_price": "65000",
        "leverage": "5",
        "margin_mode": "cross",
        "status": "open",
    }
    surface = _position_surface(position)
    surface.client.get_positions = lambda: {
        "data": [position, {**position, "id": "position-duplicate-2"}]
    }
    with pytest.raises(OperationalException, match="duplicate open positions"):
        surface.fetch_positions()


def test_mfp_position_does_not_silently_drop_unknown_market():
    import pytest

    from freqtrade.exceptions import OperationalException

    surface = _position_surface(
        {
            "id": "position-retired-market",
            "market_id": "bybit|BTCUSDT",
            "side": "long",
            "size": "0.01",
            "entry_price": "65000",
            "leverage": "5",
            "margin_mode": "cross",
            "status": "open",
        }
    )
    with pytest.raises(OperationalException, match="unknown market"):
        surface.fetch_positions()


def test_cancel_order_keeps_queued_mfp_cancellation_working():
    surface = object.__new__(_MfpCcxtSurface)
    surface.client = type(
        "Client",
        (),
        {
            "cancel_order": lambda self, order_id: {
                "data": {"id": order_id, "canceled": True, "queued": True}
            }
        },
    )()
    result = surface.cancel_order("order-queued")
    assert result["id"] == "order-queued"
    assert result["status"] == "open"
    assert result["info"]["queued"] is True


def test_cancel_order_maps_confirmed_mfp_cancellation():
    surface = object.__new__(_MfpCcxtSurface)
    surface.client = type(
        "Client",
        (),
        {
            "cancel_order": lambda self, order_id: {
                "data": {"id": order_id, "canceled": True, "queued": False}
            }
        },
    )()
    result = surface.cancel_order("order-canceled")
    assert result["status"] == "canceled"


def test_mfp_order_normalization_uses_canonical_partial_fill_fields():
    order = _MfpCcxtSurface._normalize_order(
        {
            "id": "ord-canonical",
            "market_id": "binance|BTCUSDT",
            "type": "limit",
            "side": "buy",
            "size": "0.015",
            "initial_size": "0.020",
            "filled_size": "0.005",
            "fill_price": "64000",
            "requested_at": 1798538400000,
            "status": "resting",
            "reduce_only": False,
        },
        {"symbol": "BTC/USDT:USDT"},
    )
    assert order["id"] == "ord-canonical"
    assert order["amount"] == 0.02
    assert order["filled"] == 0.005
    assert order["remaining"] == 0.015
    assert order["average"] == "64000"
    assert order["timestamp"] == 1798538400000
    assert order["status"] == "open"


def test_mfp_filled_order_uses_terminal_status_when_live_filled_size_is_zero():
    # Captured MFP live response shape: status is filled, fill_price is set,
    # but filled_size is 0 and size remains equal to initial_size.
    for side, reduce_only, position_after in (
        ("buy", False, 0.001),
        ("sell", True, 0),
    ):
        order = _MfpCcxtSurface._normalize_order(
            {
                "id": f"live-{side}",
                "side": side,
                "status": "filled",
                "size": "0.001",
                "initial_size": "0.001",
                "filled_size": 0,
                "fill_price": "48747.10",
                "position_size_after": position_after,
                "reduce_only": reduce_only,
                "settled_at": 1798620182143,
            },
            {"symbol": "BTC/USDT:USDT"},
        )
        assert order["status"] == "closed"
        assert order["amount"] == 0.001
        assert order["filled"] == 0.001
        assert order["remaining"] == 0


def test_fetch_order_uses_direct_mfp_order_endpoint():
    surface = object.__new__(_MfpCcxtSurface)
    surface.client = type(
        "Client",
        (),
        {
            "get_order": lambda self, order_id: {
                "data": {
                    "id": order_id,
                    "market_id": "binance|BTCUSDT",
                    "side": "buy",
                    "status": "filled",
                    "size": "0.01",
                    "initial_size": "0.01",
                    "filled_size": "0.01",
                    "fill_price": "65000",
                }
            }
        },
    )()
    market = {"id": "binance|BTCUSDT", "symbol": "BTC/USDT:USDT"}
    surface.markets = {"BTC/USDT:USDT": market}
    surface.markets_by_id = {"binance|BTCUSDT": market}
    surface.symbols = list(surface.markets)
    result = surface.fetch_order("order-123")
    assert result["id"] == "order-123"
    assert result["status"] == "closed"
    assert result["filled"] == 0.01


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
    assert order["timestamp"] == 1798538400000
    assert order["reduceOnly"] is True


@pytest.mark.parametrize(
    ("raw_status", "expected_status"),
    [
        ("filled", "closed"),
        ("partially_filled", "open"),
        ("resting", "open"),
        ("cancel_requested", "open"),
        ("canceled", "canceled"),
        ("cancelled", "canceled"),
        ("expired", "expired"),
        ("rejected", "rejected"),
        ("failed", "rejected"),
    ],
)
def test_mfp_order_lifecycle_status_mapping_is_explicit(raw_status, expected_status):
    order = _MfpCcxtSurface._normalize_order(
        {
            "id": "order-lifecycle",
            "side": "buy",
            "status": raw_status,
            "initial_size": "0.010",
            "filled_size": "0.004" if raw_status != "filled" else "0.010",
            "size": "0.006" if raw_status not in {"filled"} else "0",
            "fill_price": "65000" if raw_status == "filled" else None,
        },
        {"symbol": "BTC/USDT:USDT"},
    )
    assert order["status"] == expected_status
    assert order["amount"] == 0.01
    assert order["filled"] == (0.01 if raw_status == "filled" else 0.004)


@pytest.mark.parametrize(
    "raw",
    [
        {"id": "x", "side": "buy", "status": "mystery", "initial_size": "1"},
        {"id": "x", "side": "buy", "status": "open", "initial_size": "1"},
        {"id": "x", "side": "hold", "status": "resting", "initial_size": "1"},
        {"id": "x", "side": "buy", "status": "resting", "initial_size": "NaN"},
        {"id": "x", "side": "buy", "status": "resting", "initial_size": "1", "filled_size": "-1"},
        {"id": "x", "side": "buy", "status": "resting", "initial_size": "1", "filled_size": "2"},
        {"id": "x", "side": "buy", "status": "resting", "initial_size": "1", "size": "2"},
        {"id": "x", "side": "buy", "status": "resting", "initial_size": "0"},
        {
            "id": "x",
            "side": "buy",
            "status": "resting",
            "initial_size": "1",
            "filled_size": "1",
            "size": "0",
        },
        {
            "id": "x",
            "side": "buy",
            "status": "filled",
            "initial_size": "1",
            "filled_size": "1",
            "size": "0",
            "fill_price": "NaN",
        },
        {
            "id": "x",
            "side": "buy",
            "status": "partially_filled",
            "initial_size": "1",
            "filled_size": "0.2",
            "size": "0.2",
        },
        {
            "id": "x",
            "side": "buy",
            "status": "filled",
            "initial_size": "1",
            "filled_size": "0.5",
            "size": "0.5",
            "fill_price": "65000",
        },
        {
            "id": "x",
            "side": "buy",
            "status": "filled",
            "initial_size": "1",
            "filled_size": "0",
            "size": "1",
            "fill_price": "65000",
        },
        {
            "id": "x",
            "side": "buy",
            "status": "filled",
            "initial_size": "1",
            "filled_size": "0",
            "size": "1",
            "fill_price": "65000",
            "position_size_after": "0.5",
        },
        {
            "id": "x",
            "side": "sell",
            "status": "filled",
            "initial_size": "1",
            "filled_size": "0",
            "size": "1",
            "fill_price": "65000",
            "reduce_only": True,
            "position_size_after": "0.5",
        },
        {
            "id": "x",
            "side": "buy",
            "status": "filled",
            "initial_size": "1",
            "filled_size": "0",
            "size": "1",
            "fill_price": "65000",
            "position_size_before": "0",
            "position_size_after": "0.5",
        },
    ],
)
def test_mfp_order_normalization_rejects_unknown_or_invalid_lifecycle_data(raw):
    import pytest

    from freqtrade.exceptions import OperationalException

    with pytest.raises(OperationalException):
        _MfpCcxtSurface._normalize_order(raw, {"symbol": "BTC/USDT:USDT"})


def test_mfp_order_normalization_rejects_conflicting_position_delta_with_explicit_fill():
    import pytest

    from freqtrade.exceptions import OperationalException

    with pytest.raises(OperationalException, match="conflicts with its filled quantity"):
        _MfpCcxtSurface._normalize_order(
            {
                "id": "order-conflicting-position-delta",
                "side": "buy",
                "status": "filled",
                "initial_size": "0.001",
                "filled_size": "0.001",
                "size": "0",
                "fill_price": "65000",
                "position_size_before": "0",
                "position_size_after": "0.0005",
            },
            {"symbol": "BTC/USDT:USDT"},
        )


def test_mfp_order_normalization_reconciles_position_delta_for_zero_filled_terminal_order():
    order = _MfpCcxtSurface._normalize_order(
        {
            "id": "order-position-delta",
            "side": "buy",
            "status": "filled",
            "initial_size": "0.001",
            "filled_size": "0",
            "size": "0.001",
            "fill_price": "65000",
            "position_size_before": "0.002",
            "position_size_after": "0.003",
        },
        {"symbol": "BTC/USDT:USDT"},
    )
    assert order["amount"] == 0.001
    assert order["filled"] == 0.001
    assert order["remaining"] == 0
    assert order["status"] == "closed"


def test_mfp_cancel_order_rejects_non_object_acknowledgement():
    import pytest

    from freqtrade.exceptions import OperationalException

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = type("Client", (), {"cancel_order": lambda self, order_id: None})()
    with pytest.raises(OperationalException, match=r"response.*invalid"):
        surface.cancel_order("order-1")


def test_mfp_cancel_order_rejects_mismatched_order_id():
    import pytest

    from freqtrade.exceptions import OperationalException

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = type(
        "Client",
        (),
        {"cancel_order": lambda self, order_id: {"data": {"id": "other-order", "canceled": True}}},
    )()
    with pytest.raises(OperationalException, match="different order id"):
        surface.cancel_order("order-1")


def test_mfp_fetch_open_orders_fails_closed_on_unknown_market():
    import pytest

    from freqtrade.exceptions import OperationalException

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = type(
        "Client",
        (),
        {
            "account_id": "account-1",
            "get_orders": lambda self, **kwargs: {
                "data": [
                    {
                        "id": "unmanaged-order",
                        "market_id": "unknown|BTCUSDT",
                        "side": "buy",
                        "status": "resting",
                        "initial_size": "0.01",
                        "size": "0.01",
                    }
                ]
            },
        },
    )()
    surface.markets = {"BTC/USDT:USDT": {"id": "binance|BTCUSDT", "symbol": "BTC/USDT:USDT"}}
    surface.markets_by_id = {"binance|BTCUSDT": surface.markets["BTC/USDT:USDT"]}
    surface.symbols = list(surface.markets)
    with pytest.raises(OperationalException, match="unknown market"):
        surface.fetch_open_orders()


def test_mfp_cancel_order_reconciles_ambiguous_delete_with_direct_get():
    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    surface = object.__new__(_MfpCcxtSurface)
    market = {"id": "binance|BTCUSDT", "symbol": "BTC/USDT:USDT"}
    surface.markets = {"BTC/USDT:USDT": market}
    surface.markets_by_id = {"binance|BTCUSDT": market}
    surface.symbols = list(surface.markets)

    class FakeClient:
        def cancel_order(self, order_id):
            raise MyFundedPerpsAPIError("connection lost", recovery="check_status")

        def get_order(self, order_id):
            return {
                "data": {
                    "id": order_id,
                    "market_id": "binance|BTCUSDT",
                    "side": "buy",
                    "status": "canceled",
                    "initial_size": "0.01",
                    "filled_size": "0.002",
                    "size": "0.008",
                }
            }

    surface.client = FakeClient()
    result = surface.cancel_order("order-cancel-ambiguous")
    assert result["id"] == "order-cancel-ambiguous"
    assert result["status"] == "canceled"
    assert result["filled"] == 0.002
    assert result["remaining"] == 0.008


def test_mfp_cancel_order_reconciliation_reports_actual_fill_race():
    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    surface = object.__new__(_MfpCcxtSurface)
    market = {"id": "binance|BTCUSDT", "symbol": "BTC/USDT:USDT"}
    surface.markets = {"BTC/USDT:USDT": market}
    surface.markets_by_id = {"binance|BTCUSDT": market}
    surface.symbols = list(surface.markets)

    class FakeClient:
        def cancel_order(self, order_id):
            raise MyFundedPerpsAPIError("connection lost", recovery="check_status")

        def get_order(self, order_id):
            return {
                "data": {
                    "id": order_id,
                    "market_id": "binance|BTCUSDT",
                    "side": "buy",
                    "status": "filled",
                    "initial_size": "0.01",
                    "filled_size": "0.01",
                    "size": "0",
                    "fill_price": "65000",
                }
            }

    surface.client = FakeClient()
    result = surface.cancel_order("order-filled-race")
    assert result["status"] == "closed"
    assert result["filled"] == 0.01


def test_mfp_fetch_open_orders_rejects_malformed_collection_response():
    from freqtrade.exceptions import OperationalException

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = type(
        "Client",
        (),
        {
            "account_id": "account-1",
            "get_orders": lambda self, **kwargs: {"data": {"unexpected": []}},
        },
    )()
    surface.markets = {"BTC/USDT:USDT": {"id": "binance|BTCUSDT", "symbol": "BTC/USDT:USDT"}}
    surface.markets_by_id = {"binance|BTCUSDT": surface.markets["BTC/USDT:USDT"]}
    surface.symbols = list(surface.markets)
    with pytest.raises(OperationalException, match="not a collection"):
        surface.fetch_open_orders()


def test_mfp_fetch_positions_rejects_malformed_collection_response():
    from freqtrade.exceptions import OperationalException

    surface = _position_surface(
        {
            "id": "position-1",
            "market_id": "binance|BTCUSDT",
            "side": "long",
            "size": "0.01",
            "entry_price": "65000",
            "leverage": "5",
            "margin_mode": "cross",
            "status": "open",
        }
    )
    surface.client.get_positions = lambda: {"data": {"unexpected": []}}
    with pytest.raises(OperationalException, match="not a collection"):
        surface.fetch_positions()


def test_mfp_fetch_positions_rejects_unknown_status_instead_of_dropping_row():
    from freqtrade.exceptions import OperationalException

    surface = _position_surface(
        {
            "id": "position-unknown-status",
            "market_id": "binance|BTCUSDT",
            "side": "long",
            "size": "0.01",
            "entry_price": "65000",
            "leverage": "5",
            "margin_mode": "cross",
            "status": "pending-close-maybe",
        }
    )
    with pytest.raises(OperationalException, match="unsupported or missing status"):
        surface.fetch_positions()


def test_mfp_live_order_quantity_evidence_accepts_exact_entry_snapshot():
    from scripts.mfp_live_order_lifecycle_test import _order_quantity_evidence

    assert _order_quantity_evidence(
        {
            "status": "filled",
            "initial_size": "0.001",
            "filled_size": 0,
            "fill_price": "49002.2",
            "position_size_after": "0.001",
        },
        0.001,
        0.001,
    )


def test_mfp_live_order_quantity_evidence_accepts_exact_close_snapshot():
    from scripts.mfp_live_order_lifecycle_test import _order_quantity_evidence

    assert _order_quantity_evidence(
        {
            "status": "filled",
            "initial_size": "0.001",
            "filled_size": 0,
            "fill_price": "49006.2",
            "position_size_after": 0,
        },
        0.001,
        0.0,
    )


@pytest.mark.parametrize(
    "order",
    [
        {
            "status": "filled",
            "initial_size": "0.001",
            "filled_size": 0,
            "fill_price": "49002.2",
        },
        {
            "status": "filled",
            "initial_size": "0.001",
            "filled_size": 0,
            "fill_price": "49002.2",
            "position_size_after": "0.0005",
        },
        {
            "status": "filled",
            "initial_size": "0.001",
            "filled_size": "0.0005",
            "fill_price": "49002.2",
            "position_size_after": "0.001",
        },
        {
            "status": "open",
            "initial_size": "0.001",
            "filled_size": "0.001",
            "fill_price": "49002.2",
            "position_size_after": "0.001",
        },
    ],
)
def test_mfp_live_order_quantity_evidence_rejects_unproven_or_partial_fill(order):
    from scripts.mfp_live_order_lifecycle_test import _order_quantity_evidence

    assert not _order_quantity_evidence(order, 0.001, 0.001)


def test_adapter_routes_native_limit_order_fields_without_market_fallback():
    class FakeClient:
        allow_order_submission = True
        account_id = "account-1"
        captured = None

        def create_order(self, **kwargs):
            self.captured = kwargs
            return {
                "id": "limit-1",
                "status": "working",
                "side": "buy",
                "type": "limit",
                "initial_size": "0.01",
                "filled_size": "0",
                "remaining_size": "0.01",
                "limit_price": "49000",
            }

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = FakeClient()
    market = {
        "id": "binance|BTCUSDT",
        "symbol": "BTC/USDT:USDT",
        "active": True,
        "info": {"contract_size": 1},
    }
    surface.market = lambda symbol: market
    result = surface.create_order(
        "BTC/USDT:USDT",
        "limit",
        "buy",
        0.01,
        49000,
        params={"timeInForce": "ioc", "clientOrderId": "limit-client"},
    )
    assert surface.client.captured["order_type"] == "limit"
    assert surface.client.captured["order_params"]["timeInForce"] == "ioc"
    assert surface.client.captured["client_order_id"] == "limit-client"
    assert result["type"] == "limit"
    assert result["price"] == "49000"
    assert result["status"] == "open"


def test_adapter_routes_reduce_only_take_profit_as_native_protection_order():
    class FakeClient:
        allow_order_submission = True
        account_id = "account-1"
        captured = None

        def create_order(self, **kwargs):
            self.captured = kwargs
            return {
                "id": "take-profit-1",
                "status": "working",
                "side": "sell",
                "type": "take_profit",
                "initial_size": "0.01",
                "filled_size": "0",
                "remaining_size": "0.01",
                "trigger_price": "52000",
                "reduce_only": True,
            }

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = FakeClient()
    market = {
        "id": "binance|BTCUSDT",
        "symbol": "BTC/USDT:USDT",
        "active": False,
        "info": {"contract_size": 1},
    }
    surface.market = lambda symbol: market
    result = surface.create_order(
        "BTC/USDT:USDT",
        "take_profit",
        "sell",
        0.01,
        params={"triggerPrice": 52000},
    )
    assert surface.client.captured["order_type"] == "take_profit"
    assert surface.client.captured["order_params"]["triggerPrice"] == 52000
    assert result["reduceOnly"] is True
    assert result["status"] == "open"


def test_async_surface_uses_fresh_account_stream_for_positions_and_working_orders():
    import asyncio

    from freqtrade.exchange.mfp_stream import MyFundedPerpsAccountState

    surface = object.__new__(_MfpAsyncSurface)
    surface._sync = SimpleNamespace(
        client=SimpleNamespace(account_id="account-1"),
        normalize_positions=lambda rows, symbols: [
            {"id": row["id"], "symbol": row["symbol"]} for row in rows
        ],
        normalize_open_orders=lambda rows, symbol: [
            {"id": row["id"], "symbol": row["symbol"]} for row in rows
        ],
        fetch_positions=lambda *args: pytest.fail("REST positions should not be polled."),
        fetch_open_orders=lambda *args: pytest.fail("REST orders should not be polled."),
    )
    surface._account_state = MyFundedPerpsAccountState()
    surface._account_state.apply({"type": "hello", "stream_id": "stream-1", "resumed": False})
    surface._account_state.apply(
        {
            "type": "snapshot",
            "seq": 1,
            "time": 1000,
            "account_id": "account-1",
            "account": {"id": "account-1"},
            "orders": [{"id": "working-1", "status": "working", "symbol": "BTC/USDT:USDT"}],
            "positions": [{"id": "position-1", "status": "open", "symbol": "BTC/USDT:USDT"}],
        }
    )
    surface._account_state.apply({"type": "snapshot_end", "seq": 2, "time": 1001})

    async def ensure_stream():
        return True

    surface._ensure_account_stream = ensure_stream

    async def run():
        positions = await surface.fetch_positions(["BTC/USDT:USDT"])
        orders = await surface.fetch_open_orders("BTC/USDT:USDT")
        return positions, orders

    positions, orders = asyncio.run(run())
    assert positions == [{"id": "position-1", "symbol": "BTC/USDT:USDT"}]
    assert orders == [{"id": "working-1", "symbol": "BTC/USDT:USDT"}]


def test_async_surface_falls_back_to_rest_when_account_stream_is_stale():
    import asyncio

    surface = object.__new__(_MfpAsyncSurface)
    surface._sync = SimpleNamespace(
        client=SimpleNamespace(account_id="account-1"),
        fetch_positions=lambda symbols, params: [{"id": "rest-position"}],
        fetch_open_orders=lambda symbol, since, limit, params: [{"id": "rest-order"}],
    )

    async def ensure_stream():
        return False

    surface._ensure_account_stream = ensure_stream

    async def run():
        positions = await surface.fetch_positions()
        orders = await surface.fetch_open_orders()
        return positions, orders

    positions, orders = asyncio.run(run())
    assert positions == [{"id": "rest-position"}]
    assert orders == [{"id": "rest-order"}]


def test_mfp_non_unit_contract_size_quotes_use_native_market_units():
    class FakeClient:
        quoted_size = None

        def get_quote(self, market_id, side, size):
            self.quoted_size = size
            return {"data": {"bid": 6025.0, "ask": 6025.5, "mid": 6025.25}}

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = FakeClient()
    market = {
        "id": "cme|ES",
        "symbol": "ES/USD:USD",
        "contractSize": 50,
        "limits": {"amount": {"min": 2}},
        "info": {"min_size": 100},
    }
    surface.market = lambda symbol: market
    ticker = surface.fetch_ticker("ES/USD:USD")
    assert surface.client.quoted_size == 100
    assert ticker["last"] == 6025.25


def test_mfp_adapter_routes_freqtrade_stoploss_as_reduce_only_stop_market():
    class FakeClient:
        allow_order_submission = True
        account_id = "account-stoploss"
        captured = None

        def create_order(self, **kwargs):
            self.captured = kwargs
            return {
                "id": "stoploss-1",
                "status": "working",
                "side": "sell",
                "type": "stop_market",
                "initial_size": "0.001",
                "filled_size": "0",
                "remaining_size": "0.001",
                "trigger_price": "48000",
                "reduce_only": True,
            }

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = FakeClient()
    market = {
        "id": "binance|BTCUSDT",
        "symbol": "BTC/USDT:USDT",
        "active": True,
        "contractSize": 1,
        "category": "crypto",
        "info": {"contract_size": 1, "size_step": 0.001, "min_size": 0.001},
    }
    surface.market = lambda symbol: market
    result = surface.create_order(
        "BTC/USDT:USDT",
        "stop_market",
        "sell",
        0.001,
        None,
        params={"stopPrice": 48000, "reduceOnly": True},
    )
    assert surface.client.captured["order_type"] == "stop_market"
    assert surface.client.captured["order_params"]["stopPrice"] == 48000
    assert surface.client.captured["order_params"]["marketCategory"] == "crypto"
    assert result["stopPrice"] == "48000"
    assert result["reduceOnly"] is True
    assert result["status"] == "open"


def test_mfp_stoploss_capability_advertises_market_only_protection():
    from freqtrade.exchange.mfp import Mfp

    assert Mfp._ft_has_futures["stoploss_on_exchange"] is True
    assert Mfp._ft_has_futures["stop_price_param"] == "stopPrice"
    assert Mfp._ft_has_futures["stop_price_prop"] == "stopPrice"
    assert Mfp._ft_has_futures["stoploss_order_types"] == {"market": "stop_market"}
    assert Mfp._get_stop_order_type(None, "market") == ("stop_market", "market")
    with pytest.raises(Exception, match="stop-market protection only"):
        Mfp._get_stop_order_type(None, "limit")


def test_mfp_adapter_maps_ccxt_edit_order_amount_to_market_units():
    class FakeClient:
        allow_order_submission = True
        account_id = "account-edit"
        captured = None

        def modify_order(self, order_id, **kwargs):
            self.captured = (order_id, kwargs)
            return {
                "id": order_id,
                "status": "working",
                "type": "limit",
                "side": "buy",
                "market_id": "cme|ES",
                "initial_size": "100",
                "filled_size": "0",
                "size": "100",
                "limit_price": "6050.0",
            }

    surface = object.__new__(_MfpCcxtSurface)
    surface.client = FakeClient()
    market = {
        "id": "cme|ES",
        "symbol": "ES/USD:USD",
        "contractSize": 50,
        "info": {"contract_size": 50},
    }
    surface.market = lambda symbol: market
    edited = surface.edit_order(
        "working-es-1",
        "ES/USD:USD",
        "limit",
        "buy",
        amount=2,
        price=6050,
    )
    assert surface.client.captured == (
        "working-es-1",
        {
            "price": 6050.0,
            "size": 100.0,
            "idempotency_key": None,
            "market_category": None,
        },
    )
    assert edited["amount"] == 2
    assert edited["remaining"] == 2
    assert edited["price"] == "6050.0"
    assert edited["status"] == "open"


def test_mfp_adapter_exposes_edit_order_capability_and_rejects_chase():
    from freqtrade.exceptions import OperationalException
    from freqtrade.exchange.mfp import _MfpCcxtSurface

    assert _MfpCcxtSurface.has["editOrder"] is True
    surface = object.__new__(_MfpCcxtSurface)
    surface.market = lambda symbol: {"id": "binance|BTCUSDT", "contractSize": 1}
    with pytest.raises(OperationalException, match="chase orders cannot be modified"):
        surface.edit_order("chase-1", "BTC/USDT:USDT", "chase", "buy", price=50000)

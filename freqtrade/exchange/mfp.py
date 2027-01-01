"""Freqtrade exchange adapter for MyFundedPerps.

MFP is a REST/WebSocket venue, not a CCXT venue.  This adapter supplies the
small CCXT-compatible surface consumed by Freqtrade's Exchange base class.
Order mutations remain disabled unless mfp_allow_order_submission is true.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
from datetime import datetime
from typing import Any

from freqtrade.exceptions import OperationalException
from freqtrade.exchange.exchange import Exchange
from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError, MyFundedPerpsClient
from freqtrade.exchange.mfp_market_stream import (
    MyFundedPerpsMarketDataError,
    MyFundedPerpsMarketStream,
)
from freqtrade.exchange.mfp_ohlcv import candle_events_to_ohlcv
from freqtrade.exchange.mfp_stream import MyFundedPerpsAccountState, MyFundedPerpsStream


logger = logging.getLogger(__name__)


def _unwrap(value: Any) -> Any:
    if isinstance(value, dict) and "data" in value:
        return value["data"]
    return value


def _rows(value: Any) -> list[dict[str, Any]]:
    value = _unwrap(value)
    if isinstance(value, dict):
        for key in ("markets", "orders", "positions", "items", "results", "data"):
            if isinstance(value.get(key), list):
                value = value[key]
                break
    return [item for item in value if isinstance(item, dict)] if isinstance(value, list) else []


def _strict_rows(value: Any, resource: str) -> list[dict[str, Any]]:
    """Unwrap a documented collection response without hiding malformed rows."""
    value = _unwrap(value)
    if isinstance(value, dict):
        for key in ("orders", "positions", "items", "results", "data"):
            if isinstance(value.get(key), list):
                value = value[key]
                break
        else:
            raise OperationalException(f"MFP {resource} response is not a collection.")
    if not isinstance(value, list):
        raise OperationalException(f"MFP {resource} response is not a collection.")
    if any(not isinstance(item, dict) for item in value):
        raise OperationalException(f"MFP {resource} response contains a malformed row.")
    return value


def _position_timestamp_ms(value: Any) -> int | None:
    """Normalize MFP opened_at values to CCXT's millisecond timestamp."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise OperationalException("MFP position opened_at timestamp is invalid.")
    try:
        numeric = float(value)
    except (TypeError, ValueError, OverflowError):
        numeric = None
    if numeric is not None:
        if not math.isfinite(numeric) or numeric <= 0:
            raise OperationalException("MFP position opened_at timestamp is invalid.")
        # MFP may serialize Unix seconds or milliseconds depending on API version.
        return int(numeric if numeric >= 100_000_000_000 else numeric * 1000)
    try:
        iso_value = str(value).replace("Z", "+00:00")
        parsed = datetime.fromisoformat(iso_value)
        if parsed.tzinfo is None:
            parsed = datetime.fromisoformat(f"{iso_value}+00:00")
        timestamp = parsed.timestamp()
    except (TypeError, ValueError, OverflowError) as exc:
        raise OperationalException("MFP position opened_at timestamp is invalid.") from exc
    if not math.isfinite(timestamp) or timestamp <= 0:
        raise OperationalException("MFP position opened_at timestamp is invalid.")
    return int(timestamp * 1000)


def _normalize_position_row(raw: dict[str, Any], market: dict[str, Any]) -> dict[str, Any]:  # noqa: C901
    """Validate and convert one canonical MFP position row into CCXT fields."""
    side = str(raw.get("side") or "").lower()
    if side not in {"long", "short"}:
        raise OperationalException(
            f"MFP position {raw.get('id')!r} has invalid side {side!r}; "
            "the documented side must be 'long' or 'short'."
        )
    try:
        size = float(raw["size"])
        entry_price = float(raw["entry_price"])
        leverage = float(raw["leverage"])
        contract_size = float(market.get("info", {}).get("contract_size") or 1)
    except (KeyError, TypeError, ValueError) as exc:
        raise OperationalException(
            f"MFP position {raw.get('id')!r} is missing valid size, "
            "entry_price, leverage, or market contract_size."
        ) from exc
    numeric_values = (size, entry_price, leverage, contract_size)
    if not all(map(math.isfinite, numeric_values)):
        raise OperationalException(
            f"MFP position {raw.get('id')!r} contains a non-finite numeric field."
        )
    if min(numeric_values) <= 0:
        raise OperationalException(
            f"MFP position {raw.get('id')!r} contains a non-positive "
            "size, entry price, leverage, or contract size."
        )
    margin_mode = str(raw.get("margin_mode") or "").lower()
    if margin_mode not in {"cross", "isolated"}:
        raise OperationalException(
            f"MFP position {raw.get('id')!r} has unsupported margin_mode {margin_mode!r}."
        )
    isolated_margin_extra = raw.get("isolated_margin_extra")
    if isolated_margin_extra is not None:
        try:
            isolated_margin_extra = float(isolated_margin_extra)
        except (TypeError, ValueError, OverflowError) as exc:
            raise OperationalException(
                f"MFP position {raw.get('id')!r} has invalid isolated_margin_extra."
            ) from exc
        if not math.isfinite(isolated_margin_extra) or isolated_margin_extra < 0:
            raise OperationalException(
                f"MFP position {raw.get('id')!r} has invalid isolated_margin_extra."
            )
    liquidation_price = raw.get("liquidation_price")
    if liquidation_price is not None:
        try:
            liquidation_price = float(liquidation_price)
        except (TypeError, ValueError) as exc:
            raise OperationalException(
                f"MFP position {raw.get('id')!r} has invalid liquidation_price."
            ) from exc
        if not math.isfinite(liquidation_price) or liquidation_price <= 0:
            raise OperationalException(
                f"MFP position {raw.get('id')!r} has invalid liquidation_price."
            )
    position = {
        "id": str(raw.get("id") or ""),
        "symbol": market["symbol"],
        "side": side,
        "contracts": size / contract_size,
        "contractSize": contract_size,
        "entryPrice": entry_price,
        "markPrice": None,
        "unrealizedPnl": None,
        "leverage": leverage,
        "collateral": None,
        "liquidationPrice": liquidation_price,
        "initialMargin": None,
        "maintenanceMargin": None,
        "marginMode": margin_mode,
        "notional": None,
        "timestamp": _position_timestamp_ms(raw.get("opened_at")),
        "info": raw,
    }
    if not position["id"]:
        raise OperationalException("MFP returned an open position without an id.")
    return position


class _MfpCcxtSurface:
    """Minimal synchronous CCXT-shaped facade used by Freqtrade internals."""

    id = "mfp"
    name = "MyFundedPerps"
    version = "1"
    rateLimit = 250
    precisionMode = 4  # CCXT TICK_SIZE
    timeframes = {
        "1m": "1m",
        "3m": "3m",
        "5m": "5m",
        "15m": "15m",
        "30m": "30m",
        "1h": "1h",
        "2h": "2h",
        "4h": "4h",
        "8h": "8h",
        "12h": "12h",
        "1d": "1d",
        "3d": "3d",
        "1w": "1w",
        "1M": "1M",
    }
    has = {
        "fetchMarkets": True,
        "fetchTime": False,
        "fetchCurrencies": False,
        "fetchTicker": True,
        "fetchTickers": True,
        "fetchOHLCV": True,
        "fetchBalance": True,
        "createOrder": True,
        "editOrder": True,
        "fetchOrder": True,
        "fetchOpenOrders": True,
        "cancelOrder": True,
        "fetchPositions": True,
        "fetchTradingFees": False,
        "fetchOrderBook": False,
    }
    urls = {"api": {"public": "", "private": ""}}
    options: dict[str, Any] = {}
    features: dict[str, Any] = {}

    def __init__(self, config: dict[str, Any], *, async_mode: bool = False) -> None:
        self.config = config
        self.async_mode = async_mode
        ex = config.get("exchange", {})
        key = ex.get("api_key") or ex.get("key") or os.getenv("MFP_API_KEY")
        account = ex.get("account_id") or ex.get("accountId") or os.getenv("MFP_ACCOUNT_ID")
        enabled = bool(ex.get("mfp_allow_order_submission", False))
        self.client = MyFundedPerpsClient(
            api_key=key, account_id=account, allow_order_submission=enabled
        )
        self.markets: dict[str, dict[str, Any]] = {}
        self.markets_by_id: dict[str, dict[str, Any]] = {}
        self.symbols: list[str] = []
        self._stream: MyFundedPerpsMarketStream | None = None
        self._closed = False

    def close(self) -> None:
        self._closed = True
        self.client.close()

    def load_markets(self, reload: bool = False, params: dict | None = None) -> dict:
        if self.markets and not reload:
            return self.markets
        parsed: dict[str, dict[str, Any]] = {}
        for raw in _rows(self.client.get_markets(account_id=self.client.account_id)):
            provider = str(raw.get("provider") or "").lower()
            coin = str(raw.get("coin") or raw.get("symbol") or "")
            market_id = str(raw.get("market_id") or raw.get("marketId") or raw.get("id") or "")
            if not market_id and provider and coin:
                market_id = f"{provider}|{coin}"
            if not provider or not coin or not market_id:
                continue
            base = str(raw.get("base") or raw.get("base_currency") or raw.get("baseAsset") or "")
            quote = str(
                raw.get("quote") or raw.get("quote_currency") or raw.get("quoteAsset") or ""
            )
            if not base or not quote:
                normalized_coin = coin.replace("/", "").upper()
                suffix = next(
                    (
                        q
                        for q in ("USDT", "USDC", "USD", "EUR", "BTC", "ETH")
                        if normalized_coin.endswith(q) and len(normalized_coin) > len(q)
                    ),
                    None,
                )
                if suffix:
                    base = base or normalized_coin[: -len(suffix)]
                    quote = quote or suffix
                else:
                    base = base or str(raw.get("symbol") or coin)
                    quote = quote or "USD"
            symbol = str(
                raw.get("freqtrade_symbol") or raw.get("ccxt_symbol") or f"{base}/{quote}:{quote}"
            )
            # Freqtrade amounts are expressed in contracts; MFP order sizes
            # are expressed in market units. Preserve the catalogue multiplier
            # and convert at the REST boundary instead of rejecting CME markets.
            try:
                contract_size = float(raw.get("contract_size") or 1)
                size_step = float(raw.get("size_step", raw.get("amount_step", 0.001)))
            except (TypeError, ValueError, OverflowError) as exc:
                raise OperationalException(
                    f"MFP market {market_id!r} has invalid contract_size or size_step."
                ) from exc
            if (
                not math.isfinite(contract_size)
                or contract_size <= 0
                or not math.isfinite(size_step)
                or size_step <= 0
            ):
                raise OperationalException(
                    f"MFP market {market_id!r} has invalid contract_size or size_step."
                )
            raw_min_size = raw.get("min_size", raw.get("min_amount"))
            raw_max_size = raw.get("max_size")
            try:
                min_contracts = (
                    float(raw_min_size) / contract_size if raw_min_size is not None else None
                )
                max_contracts = (
                    float(raw_max_size) / contract_size if raw_max_size is not None else None
                )
            except (TypeError, ValueError, OverflowError) as exc:
                raise OperationalException(
                    f"MFP market {market_id!r} has invalid min/max size."
                ) from exc
            if any(
                value is not None and (not math.isfinite(value) or value <= 0)
                for value in (min_contracts, max_contracts)
            ):
                raise OperationalException(f"MFP market {market_id!r} has invalid min/max size.")
            # The official catalogue uses trading_enabled and reduce_only.
            active = raw.get("trading_enabled", raw.get("active", raw.get("is_active", True)))
            market = {
                "id": market_id,
                "symbol": symbol,
                "base": base,
                "quote": quote,
                "settle": quote,
                "type": "swap",
                "spot": False,
                "margin": True,
                "swap": True,
                "future": False,
                "active": bool(active),
                "contract": True,
                "contractSize": contract_size,
                "linear": True,
                "inverse": False,
                "precision": {
                    "amount": size_step / contract_size,
                    "price": raw.get("tick_size", raw.get("price_step", 0.01)),
                },
                "limits": {
                    "amount": {
                        "min": min_contracts,
                        "max": max_contracts,
                    },
                    "cost": {"min": raw.get("min_notional"), "max": None},
                    "leverage": {
                        "min": 1,
                        "max": raw.get("effective_max_leverage", raw.get("max_leverage")),
                    },
                },
                "info": raw,
                "provider": provider,
                "coin": coin,
                "category": raw.get("category"),
                "reduce_only": bool(raw.get("reduce_only", False)),
                "max_leverage": raw.get("effective_max_leverage", raw.get("max_leverage")),
            }
            parsed[symbol] = market
        if not parsed:
            raise OperationalException(
                "MFP returned no usable markets. Check API access and the /v1/markets response."
            )
        self.markets = parsed
        self.markets_by_id = {m["id"]: m for m in parsed.values()}
        self.symbols = list(parsed)
        return self.markets

    def fetch_markets(self, params: dict | None = None) -> list[dict]:
        self.load_markets(reload=True)
        return list(self.markets.values())

    def set_markets_from_exchange(self, exchange: Any) -> None:
        """Mirror the async market catalogue as Freqtrade's Exchange expects."""
        self.markets = exchange.markets
        self.markets_by_id = exchange.markets_by_id
        self.symbols = list(self.markets)

    def market(self, symbol: str) -> dict:
        self.load_markets()
        if symbol not in self.markets:
            raise OperationalException(f"Unknown MFP pair: {symbol}")
        return self.markets[symbol]

    def fetch_ticker(self, symbol: str, params: dict | None = None) -> dict:
        market = self.market(symbol)
        raw_min = market.get("limits", {}).get("amount", {}).get("min")
        if raw_min is None:
            info = market.get("info", {})
            raw_step = info.get("size_step", info.get("amount_step"))
            if raw_step is not None:
                raw_min = float(raw_step) / float(market.get("contractSize") or 1)
            else:
                raw_min = 0.001
        size_contracts = float(raw_min)
        size = size_contracts * float(market.get("contractSize") or 1)
        quote = _unwrap(self.client.get_quote(market["id"], "buy", size))
        if not isinstance(quote, dict):
            raise OperationalException("MFP quote response is invalid.")
        bid = float(quote.get("bid") or quote.get("mid") or 0)
        ask = float(quote.get("ask") or quote.get("mid") or 0)
        last_raw = quote.get("mid")
        last = (
            float(last_raw) if last_raw is not None else ((bid + ask) / 2 if bid and ask else 0.0)
        )
        if not last:
            raise OperationalException(f"MFP returned no usable quote for {symbol}.")
        return {
            "symbol": symbol,
            "timestamp": quote.get("timestamp"),
            "datetime": None,
            "high": None,
            "low": None,
            "bid": bid or None,
            "ask": ask or None,
            "last": last,
            "close": last,
            "baseVolume": None,
            "quoteVolume": None,
            "info": quote,
        }

    def fetch_tickers(self, symbols: list[str] | None = None, params: dict | None = None) -> dict:
        self.load_markets()
        selected = symbols or list(self.markets)
        return {
            symbol: self.fetch_ticker(symbol, params)
            for symbol in selected
            if symbol in self.markets
        }

    def fetch_balance(self, params: dict | None = None) -> dict:
        account = _unwrap(self.client.get_account())
        if not isinstance(account, dict):
            raise OperationalException("MFP account response is not an object.")
        risk_value = account.get("risk")
        risk: dict[str, Any] = risk_value if isinstance(risk_value, dict) else {}
        balance = account.get("balance", account.get("wallet_balance"))
        total = risk.get(
            "equity",
            account.get(
                "equity", account.get("margin_equity", account.get("marginEquity", balance))
            ),
        )
        free = risk.get(
            "available_balance",
            account.get(
                "available_balance", account.get("available_margin", account.get("availableMargin"))
            ),
        )
        used = risk.get("margin_used", account.get("margin_used"))

        # available_balance is based on realized balance minus reserved margin,
        # not equity (which can include unrealized PnL). Derive only from those
        # documented inputs; never assume all equity is free collateral.
        try:
            if free is None and balance is not None and used is not None:
                free = max(0.0, float(balance) - float(used))
            if used is None and balance is not None and free is not None:
                used = max(0.0, float(balance) - float(free))
        except (TypeError, ValueError) as exc:
            raise OperationalException("MFP account collateral fields are not numeric.") from exc
        if total is None:
            total = balance
        if total is None or free is None or used is None:
            raise OperationalException(
                "MFP account response is missing equity/balance, available_balance, "
                "or margin_used; refusing to fabricate available funds."
            )
        try:
            total_f, free_f, used_f = float(total), float(free), float(used)
        except (TypeError, ValueError) as exc:
            raise OperationalException("MFP account balance fields are not numeric.") from exc
        if not all(map(math.isfinite, (total_f, free_f, used_f))) or min(free_f, used_f) < 0:
            raise OperationalException("MFP account balance fields are invalid.")
        return {
            "USD": {"free": free_f, "used": used_f, "total": total_f},
            "free": {"USD": free_f},
            "used": {"USD": used_f},
            "total": {"USD": total_f},
            "info": account,
        }

    def normalize_positions(
        self, rows: list[dict[str, Any]], symbols: list[str] | None = None
    ) -> list[dict]:
        """Normalize already-retrieved MFP position rows into CCXT positions."""
        self.load_markets()
        output: list[dict[str, Any]] = []
        seen_market_ids: set[str] = set()
        seen_position_ids: set[str] = set()
        expected_account_id = getattr(self.client, "account_id", None)
        for raw in rows:
            position_status = str(raw.get("status") or "").lower()
            if position_status in {"closed", "liquidated", "settled"}:
                continue
            if position_status != "open":
                raise OperationalException(
                    f"MFP position {raw.get('id')!r} has unsupported or missing "
                    f"status {position_status!r}."
                )
            position_id = str(raw.get("id") or "")
            if not position_id:
                raise OperationalException("MFP returned an open position without an id.")
            if position_id in seen_position_ids:
                raise OperationalException("MFP returned a duplicate open position id.")
            seen_position_ids.add(position_id)

            raw_account_id = raw.get("account_id")
            if (
                expected_account_id
                and "account_id" in raw
                and str(raw_account_id) != str(expected_account_id)
            ):
                raise OperationalException(
                    "MFP returned an open position belonging to a different account."
                )

            market_id = str(raw.get("market_id") or "")
            if market_id in seen_market_ids:
                raise OperationalException(
                    f"MFP returned duplicate open positions for one-way market {market_id!r}."
                )
            seen_market_ids.add(market_id)
            market = self.markets_by_id.get(market_id)
            if market is None:
                raise OperationalException(
                    f"MFP returned an open position for unknown market {market_id!r}; "
                    "refusing to hide unmanaged exposure."
                )
            for field in ("provider", "coin"):
                reported = raw.get(field)
                expected = market.get(field)
                if reported is not None and expected is not None:
                    left = str(reported).lower() if field == "provider" else str(reported).upper()
                    right = str(expected).lower() if field == "provider" else str(expected).upper()
                    if left != right:
                        raise OperationalException(
                            f"MFP position {position_id!r} has a {field} that conflicts "
                            "with its market_id."
                        )
            output.append(_normalize_position_row(raw, market))
        return [position for position in output if symbols is None or position["symbol"] in symbols]

    def fetch_positions(
        self, symbols: list[str] | None = None, params: dict | None = None
    ) -> list[dict]:
        """Fetch and normalize the documented MFP one-way position schema."""
        rows = _strict_rows(self.client.get_positions(), "positions")
        return self.normalize_positions(rows, symbols)

    def fetch_ohlcv(
        self,
        symbol: str,
        timeframe: str = "5m",
        since: int | None = None,
        limit: int | None = None,
        params: dict | None = None,
    ) -> list[list]:
        market = self.market(symbol)
        count = min(max(int(limit or 500), 1), 1000)

        async def load() -> list[list]:
            stream = MyFundedPerpsMarketStream(api_key=self.client.api_key)
            try:
                await stream.connect()
                events = await stream.history(
                    market["provider"], market["coin"], timeframe, limit=count, start_time=since
                )
                return candle_events_to_ohlcv(
                    events, provider=market["provider"], symbol=market["coin"], interval=timeframe
                )
            finally:
                await stream.close()

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        if loop and loop.is_running():
            raise OperationalException(
                "Synchronous MFP history requested from a running event loop."
            )
        return asyncio.run(load())

    def _create_reduce_only_order(
        self,
        symbol: str,
        side: str,
        amount: float,
        params: dict,
        market: dict,
        order_type: str = "market",
        price: float | None = None,
    ) -> dict:
        positions = self.fetch_positions([symbol])
        market_positions = [position for position in positions if position.get("symbol") == symbol]
        if len(market_positions) > 1:
            raise OperationalException(
                f"MFP returned multiple positions for one-way market {symbol}; "
                "refusing an ambiguous close."
            )
        closing_side = "long" if side.lower() == "sell" else "short"
        position = market_positions[0] if market_positions else None
        if not position or position.get("side") != closing_side or not position.get("id"):
            raise OperationalException(
                f"No MFP {closing_side} position is available to reduce for {symbol}."
            )
        close_contracts = float(amount)
        contract_size = float(position.get("contractSize") or market.get("contractSize") or 1)
        close_size = close_contracts * contract_size
        raw_position_size = position.get("info", {}).get("size")
        position_size = (
            float(raw_position_size)
            if raw_position_size is not None
            else float(position.get("contracts") or 0) * contract_size
        )
        if not math.isfinite(close_size) or close_size <= 0:
            raise OperationalException("MFP reduce-only size must be finite and positive.")
        if position_size and close_size > position_size + max(1e-12, position_size * 1e-9):
            raise OperationalException(
                f"Requested MFP close size {close_size} market units "
                f"({close_contracts} contracts) exceeds open position size {position_size}."
            )
        normalized_type = str(order_type).lower()
        expected_price: float | None = price
        if normalized_type == "market":
            quote = _unwrap(self.client.get_quote(market["id"], side.lower(), close_size))
            if not isinstance(quote, dict):
                raise OperationalException("MFP close quote response is invalid.")
            expected_price_raw = quote.get("mid")
            if expected_price_raw is None:
                raise OperationalException("MFP close quote is missing a valid midpoint.")
            try:
                expected_price = float(expected_price_raw)
            except (TypeError, ValueError) as exc:
                raise OperationalException("MFP close quote midpoint is not numeric.") from exc
            if not math.isfinite(expected_price) or expected_price <= 0:
                raise OperationalException("MFP close quote midpoint is invalid.")
        if normalized_type == "conditional":
            trigger_market_id = params.get("triggerMarketId", params.get("trigger_market_id"))
            if trigger_market_id == market["id"]:
                raise OperationalException(
                    "MFP conditional close trigger_market_id must differ from the execution market."
                )
        return _unwrap(
            self.client.close_position(
                str(position["id"]),
                expected_price=expected_price,
                size=close_size,
                idempotency_key=params.get("idempotencyKey"),
                client_order_id=params.get("clientOrderId"),
                order_type=normalized_type,
                order_params={
                    **params,
                    "marketId": market["id"],
                    "marketCategory": market.get("category"),
                },
            )
        )

    def _create_open_order(
        self,
        order_type: str,
        side: str,
        amount: float,
        price: float | None,
        params: dict,
        market: dict,
        account_id: str,
    ) -> dict:
        policy_params = dict(params)
        policy_params["marketId"] = market["id"]
        if market.get("category"):
            policy_params["marketCategory"] = str(market["category"])
        return _unwrap(
            self.client.create_order(
                market_id=market["id"],
                side=side.lower(),
                size=float(amount) * float(market.get("contractSize") or 1),
                expected_price=price,
                leverage=float(params.get("leverage", 1)),
                margin_mode=str(params.get("marginMode", "cross")),
                order_type=order_type.lower(),
                account_id=account_id,
                client_order_id=params.get("clientOrderId"),
                idempotency_key=params.get("idempotencyKey"),
                order_params=policy_params,
            )
        )

    def create_order(  # noqa: C901
        self,
        symbol: str,
        order_type: str,
        side: str,
        amount: float,
        price: float | None = None,
        params: dict | None = None,
    ) -> dict:
        if not self.client.allow_order_submission:
            raise OperationalException(
                "MFP order submission is locked. Set exchange.mfp_allow_order_submission=true "
                "only after explicit live-trading authorization and completion "
                "of the live safety checklist."
            )
        market = self.market(symbol)
        params = params or {}
        market_contract_size = float(market.get("contractSize") or 1)
        if not math.isfinite(market_contract_size) or market_contract_size <= 0:
            raise OperationalException(f"MFP market {symbol} has invalid contractSize.")
        try:
            amount_contracts = float(amount)
        except (TypeError, ValueError, OverflowError) as exc:
            raise OperationalException("MFP order amount must be finite and positive.") from exc
        if not math.isfinite(amount_contracts) or amount_contracts <= 0:
            raise OperationalException("MFP order amount must be finite and positive.")
        market_size = amount_contracts * market_contract_size
        size_step = float(
            market.get("info", {}).get("size_step")
            or market.get("info", {}).get("amount_step")
            or (0.001 if math.isclose(market_contract_size, 1.0) else market_contract_size)
        )
        min_market_size = float(
            market.get("info", {}).get("min_size")
            or market.get("info", {}).get("min_amount")
            or size_step
        )
        max_market_size_raw = market.get("info", {}).get("max_size")
        try:
            max_market_size = (
                float(max_market_size_raw) if max_market_size_raw is not None else None
            )
        except (TypeError, ValueError, OverflowError) as exc:
            raise OperationalException(f"MFP market {symbol} has invalid max_size.") from exc
        size_tolerance = max(1e-12, abs(market_size) * 1e-9)
        if not math.isfinite(size_step) or size_step <= 0:
            raise OperationalException(f"MFP market {symbol} has invalid size_step.")
        if not math.isclose(
            market_size / size_step,
            round(market_size / size_step),
            rel_tol=0.0,
            abs_tol=1e-8,
        ):
            raise OperationalException(
                f"MFP order size {market_size} is not a multiple of market size_step {size_step}."
            )
        if market_size + size_tolerance < min_market_size:
            raise OperationalException(
                f"MFP order size {market_size} is below market min_size {min_market_size}."
            )
        if max_market_size is not None:
            if not math.isfinite(max_market_size) or max_market_size <= 0:
                raise OperationalException(f"MFP market {symbol} has invalid max_size.")
            if market_size > max_market_size + size_tolerance:
                raise OperationalException(
                    f"MFP order size {market_size} exceeds market max_size {max_market_size}."
                )
        try:
            requested_leverage = float(params.get("leverage", 1))
        except (TypeError, ValueError, OverflowError) as exc:
            raise OperationalException("MFP order leverage must be numeric.") from exc
        if not math.isfinite(requested_leverage) or requested_leverage <= 0:
            raise OperationalException("MFP order leverage must be finite and positive.")
        maximum_leverage = market.get("max_leverage")
        if maximum_leverage is not None:
            try:
                maximum_leverage = float(maximum_leverage)
            except (TypeError, ValueError, OverflowError) as exc:
                raise OperationalException(
                    f"MFP market {symbol} has invalid maximum leverage."
                ) from exc
            if not math.isfinite(maximum_leverage) or maximum_leverage <= 0:
                raise OperationalException(f"MFP market {symbol} has invalid maximum leverage.")
            if requested_leverage > maximum_leverage:
                raise OperationalException(
                    f"Requested leverage {requested_leverage} exceeds MFP effective "
                    f"market leverage limit {maximum_leverage} for {symbol}."
                )
        supported_order_types = {
            "market",
            "limit",
            "chase",
            "stop_market",
            "stop_limit",
            "take_market",
            "take_limit",
            "take_profit",
            "conditional",
        }
        normalized_order_type = str(order_type).lower()
        if normalized_order_type not in supported_order_types:
            raise OperationalException(
                f"Unsupported MFP order type {order_type!r}; expected one of "
                f"{', '.join(sorted(supported_order_types))}."
            )
        account_id = self.client.account_id
        if not account_id:
            raise OperationalException("Set MFP_ACCOUNT_ID or exchange.account_id.")
        is_reduce_only = bool(params.get("reduceOnly")) or normalized_order_type == "take_profit"
        if not is_reduce_only and market.get("reduce_only"):
            raise OperationalException(
                f"MFP marks {symbol} reduce-only; opening or increasing exposure is forbidden."
            )
        if not is_reduce_only and not market.get("active", True):
            raise OperationalException(f"MFP has disabled trading for {symbol}.")
        if side.lower() not in {"buy", "sell"}:
            raise OperationalException(f"Unsupported MFP order side: {side!r}.")
        if is_reduce_only and normalized_order_type in {"market", "limit", "conditional"}:
            response = self._create_reduce_only_order(
                symbol,
                side,
                amount,
                params,
                market,
                order_type=normalized_order_type,
                price=price,
            )
        else:
            response = self._create_open_order(
                normalized_order_type, side, amount, price, params, market, account_id
            )
        if not isinstance(response, dict):
            raise OperationalException("MFP create-order response is invalid.")
        return self._normalize_order(response, market)

    def fetch_order(
        self, order_id: str, symbol: str | None = None, params: dict | None = None
    ) -> dict:
        # Use MFP's direct order endpoint; the recent-orders list is bounded and
        # must not be treated as a complete historical order lookup.
        self.load_markets()
        raw = _unwrap(self.client.get_order(str(order_id)))
        if not isinstance(raw, dict):
            raise OperationalException(f"MFP order {order_id} response is invalid.")
        market = (
            self.market(symbol)
            if symbol
            else self.markets_by_id.get(str(raw.get("market_id") or ""))
        )
        if not market:
            raise OperationalException("MFP order response has no recognized market.")
        return self._normalize_order(raw, market)

    def normalize_open_orders(
        self, rows: list[dict[str, Any]], symbol: str | None = None
    ) -> list[dict]:
        """Normalize working orders from REST or the account-stream cache."""
        self.load_markets()
        result = []
        for raw in rows:
            market = self.markets_by_id.get(str(raw.get("market_id") or ""))
            if market is None:
                raise OperationalException(
                    "MFP returned a working order for an unknown market; "
                    "refusing to hide potentially unmanaged exposure."
                )
            if symbol is None or market["symbol"] == symbol:
                normalized = self._normalize_order(raw, market)
                if normalized["status"] == "open":
                    result.append(normalized)
        return result

    def fetch_open_orders(
        self,
        symbol: str | None = None,
        since: int | None = None,
        limit: int | None = None,
        params: dict | None = None,
    ) -> list[dict]:
        rows = _strict_rows(
            self.client.get_orders(account_id=self.client.account_id, status="working"),
            "working orders",
        )
        return self.normalize_open_orders(rows, symbol)

    def set_position_exit_orders(
        self,
        position_id: str,
        expected_position_size: float,
        expected_orders: list[dict],
        operations: list[dict],
        idempotency_key: str | None = None,
    ) -> dict:
        """Expose MFP's atomic, snapshot-checked TP/SL OCO endpoint."""
        return _unwrap(
            self.client.set_position_exit_orders(
                position_id,
                expected_position_size,
                expected_orders,
                operations,
                idempotency_key=idempotency_key,
            )
        )

    def set_attached_exits(
        self,
        order_id: str,
        *,
        take_profit_price: float | object | None = ...,
        stop_loss_price: float | object | None = ...,
        replace_overlapping_exits: bool = False,
        idempotency_key: str | None = None,
    ) -> dict:
        """Expose MFP's attached TP/SL update for eligible working entries."""
        return _unwrap(
            self.client.set_attached_exits(
                order_id,
                take_profit_price=take_profit_price,
                stop_loss_price=stop_loss_price,
                replace_overlapping_exits=replace_overlapping_exits,
                idempotency_key=idempotency_key,
            )
        )

    def edit_order(
        self,
        id: str,  # noqa: A002
        symbol: str,
        order_type: str,
        side: str,
        amount: float | None = None,
        price: float | None = None,
        params: dict | None = None,
    ) -> dict:
        """Map CCXT edit_order to MFP's working-order PATCH endpoint."""
        market = self.market(symbol)
        if str(order_type or "").lower() == "chase":
            raise OperationalException(
                "MFP chase orders cannot be modified; cancel and replace the order."
            )
        changes: dict[str, float] = {}
        if price is not None:
            changes["price"] = float(price)
        if amount is not None:
            changes["size"] = float(amount) * float(market.get("contractSize") or 1)
        if not changes:
            raise OperationalException("MFP order edit requires a new price and/or amount.")
        response = _unwrap(
            self.client.modify_order(
                str(id),
                price=changes.get("price"),
                size=changes.get("size"),
                idempotency_key=(params or {}).get("idempotencyKey"),
                market_category=market.get("category"),
            )
        )
        if not isinstance(response, dict):
            raise OperationalException("MFP order edit response is malformed.")
        return self._normalize_order(response, market)

    def cancel_order(
        self, order_id: str, symbol: str | None = None, params: dict | None = None
    ) -> dict:
        try:
            result = _unwrap(self.client.cancel_order(order_id))
        except MyFundedPerpsAPIError as exc:
            if exc.recovery != "check_status":
                raise
            # DELETE may have reached MFP even when the response was lost.
            # Resolve the existing order with a read-only GET; never retry DELETE.
            reconciled = self.fetch_order(order_id, symbol=symbol, params=params)
            if reconciled["status"] not in {"canceled", "expired", "closed", "open", "rejected"}:
                raise OperationalException(
                    f"MFP cancellation outcome for order {order_id} is unresolved."
                ) from exc
            return reconciled
        if not isinstance(result, dict):
            raise OperationalException(
                f"MFP cancellation response for order {order_id} is invalid; "
                "the order state must be reconciled with fetch_order."
            )
        # A queued cancellation is not terminal. Likewise, an incomplete
        # acknowledgement must never be interpreted as a confirmed cancellation.
        if result.get("queued") is True:
            status = "open"
        elif result.get("canceled") is True:
            status = "canceled"
        else:
            status = "open"
        returned_id = str(result.get("id") or order_id)
        if returned_id != str(order_id):
            raise OperationalException(
                "MFP cancellation response returned a different order id; "
                "the order state must be reconciled manually."
            )
        return {"id": returned_id, "status": status, "info": result}

    @staticmethod
    def _normalize_order(raw: dict, market: dict) -> dict:  # noqa: C901
        raw_status = str(raw.get("status") or "").lower().replace("-", "_")
        status = {
            "filled": "closed",
            "partially_filled": "open",
            "partiallyfilled": "open",
            "resting": "open",
            "working": "open",
            "pending": "open",
            "accepted": "open",
            "new": "open",
            "cancel_requested": "open",
            "cancelled": "canceled",
            "canceled": "canceled",
            "expired": "expired",
            "rejected": "rejected",
            "failed": "rejected",
        }.get(raw_status)
        if status is None:
            raise OperationalException(
                f"MFP order has unsupported or missing status {raw_status!r}; "
                "refusing to guess its lifecycle state."
            )

        order_id = str(raw.get("id") or raw.get("order_id") or "")
        if not order_id:
            raise OperationalException("MFP returned an order without an id.")
        side = str(raw.get("side") or "").lower()
        if side not in {"buy", "sell"}:
            raise OperationalException(
                f"MFP order {order_id!r} has unsupported or missing side {side!r}."
            )

        # MFP initial_size is the original quantity; size is the remaining
        # quantity after partial fills. Never use the residual size as the
        # original amount when a filled quantity is also present.
        amount_raw = raw.get(
            "initial_size",
            raw.get("original_size", raw.get("amount")),
        )
        filled_raw = raw.get("filled_size", raw.get("filled", raw.get("executed_size", 0)))
        remaining_raw = raw.get("remaining_size", raw.get("remaining"))
        if remaining_raw is None and "initial_size" in raw and "size" in raw:
            remaining_raw = raw.get("size")
        try:
            filled = float(filled_raw or 0)
            if amount_raw is None and raw.get("size") is not None:
                # Legacy/alternate response shape reports residual size and
                # executed size without initial_size.
                amount_raw = float(raw["size"]) + filled
            if amount_raw is None:
                raise ValueError("order amount is missing")
            amount = float(amount_raw)
            if remaining_raw is None:
                remaining_raw = 0 if raw_status == "filled" else max(0.0, amount - filled)
            remaining = float(remaining_raw)
        except (TypeError, ValueError, OverflowError) as exc:
            raise OperationalException(
                f"MFP order {order_id!r} has invalid amount/fill/remaining quantities."
            ) from exc
        if (
            not all(map(math.isfinite, (amount, filled, remaining)))
            or amount <= 0
            or filled < 0
            or remaining < 0
            or filled > amount
            or remaining > amount
        ):
            raise OperationalException(
                f"MFP order {order_id!r} has inconsistent or non-finite quantities."
            )

        fill_price = raw.get(
            "fill_price", raw.get("average_price", raw.get("average", raw.get("avg_fill_price")))
        )
        # MFP's captured terminal response can contain filled_size=0 while
        # size still equals initial_size. Do not infer execution from status or
        # fill_price alone: require a consistent position-size transition.
        if raw_status == "filled":
            # When the API supplies both sides of the position transition,
            # reconcile them even if filled_size is non-zero. Explicit order
            # quantity and account-position evidence must never contradict.
            position_before_evidence = raw.get(
                "position_size_before", raw.get("positionSizeBefore")
            )
            position_after_evidence = raw.get("position_size_after", raw.get("positionSizeAfter"))
            if position_before_evidence is not None and position_after_evidence is not None:
                try:
                    before_value = float(position_before_evidence)
                    after_value = float(position_after_evidence)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise OperationalException(
                        f"MFP order {order_id!r} has invalid position-size transition evidence."
                    ) from exc
                if (
                    not math.isfinite(before_value)
                    or not math.isfinite(after_value)
                    or before_value < 0
                    or after_value < 0
                    or not math.isclose(
                        abs(after_value - before_value),
                        amount,
                        rel_tol=1e-9,
                        abs_tol=1e-12,
                    )
                ):
                    raise OperationalException(
                        f"MFP order {order_id!r} has position-size transition evidence "
                        "that conflicts with its filled quantity."
                    )
            if filled == 0:
                if fill_price is None:
                    raise OperationalException(
                        f"MFP order {order_id!r} is marked filled but has no execution price."
                    )
                position_after_raw = raw.get("position_size_after", raw.get("positionSizeAfter"))
                if position_after_raw is None:
                    raise OperationalException(
                        f"MFP order {order_id!r} reports zero filled_size without "
                        "position_size_after; exact execution quantity cannot be reconciled."
                    )
                try:
                    position_after = float(position_after_raw)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise OperationalException(
                        f"MFP order {order_id!r} has invalid position_size_after."
                    ) from exc
                if not math.isfinite(position_after) or position_after < 0:
                    raise OperationalException(
                        f"MFP order {order_id!r} has invalid position_size_after."
                    )

                position_before_raw = raw.get("position_size_before", raw.get("positionSizeBefore"))
                reduce_only = bool(raw.get("reduce_only", raw.get("reduceOnly", False)))
                if position_before_raw is not None:
                    try:
                        position_before = float(position_before_raw)
                    except (TypeError, ValueError, OverflowError) as exc:
                        raise OperationalException(
                            f"MFP order {order_id!r} has invalid position_size_before."
                        ) from exc
                    if not math.isfinite(position_before) or position_before < 0:
                        raise OperationalException(
                            f"MFP order {order_id!r} has invalid position_size_before."
                        )
                    executed_delta = abs(position_after - position_before)
                    quantity_matches = math.isclose(
                        executed_delta, amount, rel_tol=1e-9, abs_tol=1e-12
                    )
                elif reduce_only:
                    # Without a before snapshot, only a complete flatten is
                    # unambiguous for the MFP reduce-only close response.
                    quantity_matches = math.isclose(position_after, 0.0, rel_tol=0.0, abs_tol=1e-12)
                else:
                    # Without a before snapshot, only a flat-to-position entry
                    # whose resulting net size equals this order is provable.
                    quantity_matches = math.isclose(
                        position_after, amount, rel_tol=1e-9, abs_tol=1e-12
                    )
                if not quantity_matches:
                    raise OperationalException(
                        f"MFP order {order_id!r} is marked filled but its position-size "
                        "transition does not prove the requested quantity executed."
                    )
                filled = amount
            elif not math.isclose(filled, amount, rel_tol=1e-9, abs_tol=1e-12):
                raise OperationalException(
                    f"MFP order {order_id!r} is marked filled with a partial filled_size."
                )
            explicit_remaining = raw.get("remaining_size", raw.get("remaining"))
            if explicit_remaining is not None:
                try:
                    explicit_remaining_value = float(explicit_remaining)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise OperationalException(
                        f"MFP order {order_id!r} has invalid remaining quantity."
                    ) from exc
                if not math.isfinite(explicit_remaining_value) or not math.isclose(
                    explicit_remaining_value, 0.0, rel_tol=0.0, abs_tol=1e-12
                ):
                    raise OperationalException(
                        f"MFP order {order_id!r} is marked filled but reports a non-zero remainder."
                    )
            remaining = 0.0

        if status == "open" and (
            remaining <= 0
            or filled >= amount
            or not math.isclose(filled + remaining, amount, rel_tol=1e-6, abs_tol=1e-10)
        ):
            raise OperationalException(
                f"MFP order {order_id!r} is marked working with no executable remainder."
            )
        if fill_price is not None:
            try:
                normalized_fill_price = float(fill_price)
            except (TypeError, ValueError, OverflowError) as exc:
                message = f"MFP order {order_id!r} has an invalid fill price."
                raise OperationalException(message) from exc
            if not math.isfinite(normalized_fill_price) or normalized_fill_price <= 0:
                raise OperationalException(f"MFP order {order_id!r} has an invalid fill price.")
        timestamp = raw.get("requested_at", raw.get("created_at_ms", raw.get("timestamp")))
        if timestamp is None and raw.get("created_at"):
            try:
                timestamp = _position_timestamp_ms(raw["created_at"])
            except (TypeError, ValueError, OverflowError, OperationalException):
                timestamp = None

        contract_size = float(
            market.get("contractSize") or market.get("info", {}).get("contract_size") or 1
        )
        if not math.isfinite(contract_size) or contract_size <= 0:
            raise OperationalException(
                f"MFP market {market.get('id')!r} has invalid contract size."
            )
        return {
            "id": order_id,
            "clientOrderId": raw.get("client_order_id", raw.get("clientOrderId")),
            "timestamp": timestamp,
            "datetime": raw.get("created_at", raw.get("datetime")),
            "lastTradeTimestamp": raw.get(
                "settled_at",
                raw.get("canceled_at", raw.get("updated_at_ms", raw.get("updated_at"))),
            ),
            "symbol": market["symbol"],
            "type": str(
                raw.get("type") or raw.get("mode") or raw.get("order_type") or "market"
            ).lower(),
            "side": side,
            "price": raw.get("limit_price", raw.get("price", raw.get("expected_price"))),
            "stopPrice": raw.get(
                "trigger_price",
                raw.get("triggerPrice", raw.get("stop_price", raw.get("stopPrice"))),
            ),
            "average": fill_price,
            "amount": amount / contract_size,
            "filled": filled / contract_size,
            "remaining": remaining / contract_size,
            "cost": raw.get("notional", raw.get("cost", raw.get("filled_notional"))),
            "status": status,
            "fee": raw.get("fee"),
            "reduceOnly": bool(raw.get("reduce_only", raw.get("reduceOnly", False))),
            "info": raw,
        }


class _MfpAsyncSurface:
    """Async facade composed around the synchronous MFP REST implementation."""

    def __init__(self, config: dict[str, Any]) -> None:
        self._sync = _MfpCcxtSurface(config, async_mode=True)
        self._stream_lock = asyncio.Lock()
        self._stream: MyFundedPerpsMarketStream | None = None
        self._candle_tasks: dict[tuple[str, str, str], asyncio.Task] = {}
        self._candle_cache: dict[tuple[str, str, str], dict[int, dict[str, Any]]] = {}
        self._account_stream_lock = asyncio.Lock()
        self._account_stream: MyFundedPerpsStream | None = None
        self._account_stream_task: asyncio.Task | None = None
        self._account_state = MyFundedPerpsAccountState()
        self._account_stream_ready = asyncio.Event()
        # Freqtrade probes these CCXT session attributes during shutdown.
        self.session = None
        self.socks_proxy_sessions = None

    def __getattr__(self, name: str) -> Any:
        # Share the normalized market catalogue and client without inheriting
        # synchronous method signatures that the async facade must override.
        sync_surface = object.__getattribute__(self, "_sync")
        return getattr(sync_surface, name)

    async def close(self) -> None:
        for task in list(getattr(self, "_candle_tasks", {}).values()):
            task.cancel()
        for task in list(getattr(self, "_candle_tasks", {}).values()):
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._candle_tasks.clear()
        self._candle_cache.clear()
        if self._stream is not None:
            await self._stream.close()
            self._stream = None
        if self._account_stream is not None:
            self._account_stream.close()
        account_task = self._account_stream_task
        if account_task is not None:
            account_task.cancel()
            try:
                await account_task
            except asyncio.CancelledError:
                pass
            self._account_stream_task = None
        self._account_stream = None
        self._sync.client.close()

    async def _consume_account_stream(self) -> None:  # noqa: C901
        stream = self._account_stream
        if stream is None:
            return
        try:
            async for frame in stream.events():
                if not self._account_state.apply(frame):
                    logger.warning(
                        "MFP account stream state is stale; reconnecting for a complete snapshot."
                    )
                    self._account_stream_ready.clear()
                    await stream.reconnect_fresh()
                    self._account_state.reset()
                    continue

                # Keep event-driven policy changes in the same cache used by
                # the order preflight. Do not poll the policy endpoint on a timer.
                if frame.get("type") in {"snapshot", "account"}:
                    account_id = str(frame.get("account_id") or "")
                    account = frame.get("account")
                    changes = frame.get("changes")
                    candidate = account.get("trading_policy") if isinstance(account, dict) else None
                    if candidate is None:
                        candidate = frame.get("trading_policy")
                    if candidate is None and isinstance(changes, dict):
                        candidate = changes.get("trading_policy")
                    if (
                        account_id
                        and isinstance(candidate, dict)
                        and isinstance(candidate.get("limits"), dict)
                    ):
                        policy = dict(candidate)
                        if frame.get("locked_out") is True:
                            policy["manual_trading_blocked"] = True
                        self._sync.client.cache_trading_policy(account_id, policy)
                    elif account_id and (
                        "locked_out" in frame
                        or (
                            isinstance(changes, dict)
                            and any(
                                key in changes
                                for key in (
                                    "trading_policy",
                                    "manual_trading_blocked",
                                    "copy_follower_locked",
                                    "copy_scope_blocked",
                                )
                            )
                        )
                    ):
                        self._sync.client.invalidate_trading_policy(account_id)

                if self._account_state.ready and not self._account_state.stale:
                    self._account_stream_ready.set()
        except asyncio.CancelledError:
            raise
        except Exception:
            self._account_state.stale = True
            self._account_state.ready = False
            self._account_stream_ready.clear()
            logger.warning("MFP account stream stopped; REST fallback is active.", exc_info=True)

    async def _ensure_account_stream(self) -> bool:
        """Wait briefly for a complete stream snapshot; otherwise use REST."""
        if self._account_state.is_fresh():
            account_id = str(self._sync.client.account_id or "")
            return bool(account_id and account_id in self._account_state.snapshot_accounts)
        async with self._account_stream_lock:
            if self._account_stream_task is None or self._account_stream_task.done():
                if self._account_stream is not None:
                    self._account_stream.close()
                    self._account_stream = None
                self._account_state.reset()
                self._account_stream_ready.clear()
                self._account_stream = MyFundedPerpsStream(api_key=self._sync.client.api_key)
                self._account_stream_task = asyncio.create_task(
                    self._consume_account_stream(),
                    name="mfp-account-stream",
                )
        try:
            await asyncio.wait_for(self._account_stream_ready.wait(), timeout=8.0)
        except TimeoutError:
            return False
        account_id = str(self._sync.client.account_id or "")
        return bool(
            account_id
            and account_id in self._account_state.snapshot_accounts
            and self._account_state.is_fresh()
        )

    async def load_markets(self, reload: bool = False, params: dict | None = None) -> dict:
        return await asyncio.to_thread(self._sync.load_markets, reload, params)

    async def fetch_markets(self, params: dict | None = None) -> list[dict]:
        return await asyncio.to_thread(self._sync.fetch_markets, params)

    async def fetch_ticker(self, symbol: str, params: dict | None = None) -> dict:
        return await asyncio.to_thread(self._sync.fetch_ticker, symbol, params)

    async def fetch_tickers(
        self, symbols: list[str] | None = None, params: dict | None = None
    ) -> dict:
        return await asyncio.to_thread(self._sync.fetch_tickers, symbols, params)

    async def fetch_balance(self, params: dict | None = None) -> dict:
        return await asyncio.to_thread(self._sync.fetch_balance, params)

    async def fetch_positions(
        self, symbols: list[str] | None = None, params: dict | None = None
    ) -> list[dict]:
        if await self._ensure_account_stream():
            account_id = str(self._sync.client.account_id)
            rows = self._account_state.open_positions(account_id)
            return await asyncio.to_thread(self._sync.normalize_positions, rows, symbols)
        return await asyncio.to_thread(self._sync.fetch_positions, symbols, params)

    async def _consume_candle_subscription(
        self,
        cache_key: tuple[str, str, str],
        events: Any,
    ) -> None:
        """Maintain a bounded last-event-wins cache for one candle topic."""
        try:
            async for event in events:
                if not isinstance(event, dict) or event.get("type") != "candle":
                    continue
                open_time = event.get("openTime")
                if isinstance(open_time, bool) or not isinstance(open_time, int) or open_time < 0:
                    logger.warning("Ignoring malformed MFP live candle openTime.")
                    continue
                cache = self._candle_cache.setdefault(cache_key, {})
                cache[open_time] = event
                if len(cache) > 2000:
                    for old_time in sorted(cache)[:-2000]:
                        cache.pop(old_time, None)
        except asyncio.CancelledError:
            raise
        except MyFundedPerpsMarketDataError:
            logger.warning("MFP candle subscription ended; it will be restored on the next fetch.")
        except Exception:
            logger.warning(
                "MFP candle subscription failed; it will be restored on the next fetch.",
                exc_info=True,
            )

    async def _ensure_candle_subscription(
        self, market: dict[str, Any], timeframe: str
    ) -> tuple[MyFundedPerpsMarketStream, tuple[str, str, str]]:
        """Reuse one multiplexed socket and one subscription for each candle topic."""
        cache_key = (market["provider"], market["coin"], timeframe)
        async with self._stream_lock:
            if self._stream is None:
                self._stream = MyFundedPerpsMarketStream(api_key=self.client.api_key)
            # A drained/disconnected socket fails every topic iterator. Replace
            # that shared socket once, then allow each topic to resubscribe on
            # its next Freqtrade fetch; never keep sending requests to a draining
            # socket merely because the WebSocket object is still non-null.
            if any(task.done() for task in self._candle_tasks.values()):
                for task in self._candle_tasks.values():
                    if not task.done():
                        task.cancel()
                for task in self._candle_tasks.values():
                    if not task.done():
                        try:
                            await task
                        except asyncio.CancelledError:
                            pass
                self._candle_tasks.clear()
                await self._stream.close()
                self._stream = MyFundedPerpsMarketStream(api_key=self.client.api_key)

            stream = self._stream
            await stream.connect()
            candle_task = self._candle_tasks.get(cache_key)
            if candle_task is None or candle_task.done():
                _, events = await stream.subscribe_candles(
                    market["provider"],
                    market["coin"],
                    [timeframe],
                    history_limit=0,
                )
                self._candle_tasks[cache_key] = asyncio.create_task(
                    self._consume_candle_subscription(cache_key, events),
                    name=f"mfp-candles-{market['coin']}-{timeframe}",
                )
        return stream, cache_key

    async def fetch_ohlcv(
        self,
        symbol: str,
        timeframe: str = "5m",
        since: int | None = None,
        limit: int | None = None,
        params: dict | None = None,
    ) -> list[list]:
        """Backfill history and merge it with the persistent live candle subscription."""
        await self.load_markets()
        market = self.markets.get(symbol)
        if market is None:
            raise OperationalException(f"Unknown MFP pair: {symbol}")
        count = min(max(int(limit or 500), 1), 1000)
        stream, cache_key = await self._ensure_candle_subscription(market, timeframe)

        # History is the recovery/backfill source on every fetch. The socket
        # subscription remains active between calls and supplies low-latency
        # updates to the same openTime-keyed cache.
        history_events = await stream.history(
            market["provider"],
            market["coin"],
            timeframe,
            limit=count,
            start_time=since,
        )
        cache = self._candle_cache.setdefault(cache_key, {})
        for event in history_events:
            if not isinstance(event, dict) or event.get("type") not in (None, "candle"):
                continue
            open_time = event.get("openTime")
            if isinstance(open_time, int) and not isinstance(open_time, bool) and open_time >= 0:
                cached = cache.get(open_time)
                # A retained-history final candle must replace a live partial
                # update for the same bar. Do not replace an already-final live
                # event, which may be newer than the history snapshot.
                if cached is None or (
                    event.get("isFinal") is True and cached.get("isFinal") is not True
                ):
                    cache[open_time] = event
        if len(cache) > 2000:
            for old_time in sorted(cache)[:-2000]:
                cache.pop(old_time, None)

        merged = [
            event
            for event in cache.values()
            if since is None or int(event.get("openTime", -1)) >= since
        ]
        rows = candle_events_to_ohlcv(
            merged,
            provider=market["provider"],
            symbol=market["coin"],
            interval=timeframe,
        )
        return rows[-count:]

    async def create_order(
        self,
        symbol: str,
        order_type: str,
        side: str,
        amount: float,
        price: float | None = None,
        params: dict | None = None,
    ) -> dict:
        return await asyncio.to_thread(
            self._sync.create_order, symbol, order_type, side, amount, price, params
        )

    async def fetch_order(
        self,
        order_id: str,
        symbol: str | None = None,
        params: dict | None = None,
    ) -> dict:
        return await asyncio.to_thread(self._sync.fetch_order, order_id, symbol, params)

    async def fetch_open_orders(
        self,
        symbol: str | None = None,
        since: int | None = None,
        limit: int | None = None,
        params: dict | None = None,
    ) -> list[dict]:
        if await self._ensure_account_stream():
            account_id = str(self._sync.client.account_id)
            rows = self._account_state.working_orders(account_id)
            return await asyncio.to_thread(self._sync.normalize_open_orders, rows, symbol)
        return await asyncio.to_thread(self._sync.fetch_open_orders, symbol, since, limit, params)

    async def set_position_exit_orders(
        self,
        position_id: str,
        expected_position_size: float,
        expected_orders: list[dict],
        operations: list[dict],
        idempotency_key: str | None = None,
    ) -> dict:
        return await asyncio.to_thread(
            self._sync.set_position_exit_orders,
            position_id,
            expected_position_size,
            expected_orders,
            operations,
            idempotency_key,
        )

    async def set_attached_exits(
        self,
        order_id: str,
        *,
        take_profit_price: float | object | None = ...,
        stop_loss_price: float | object | None = ...,
        replace_overlapping_exits: bool = False,
        idempotency_key: str | None = None,
    ) -> dict:
        return await asyncio.to_thread(
            self._sync.set_attached_exits,
            order_id,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            replace_overlapping_exits=replace_overlapping_exits,
            idempotency_key=idempotency_key,
        )

    async def edit_order(
        self,
        id: str,  # noqa: A002
        symbol: str,
        order_type: str,
        side: str,
        amount: float | None = None,
        price: float | None = None,
        params: dict | None = None,
    ) -> dict:
        return await asyncio.to_thread(
            self._sync.edit_order,
            id,
            symbol,
            order_type,
            side,
            amount,
            price,
            params,
        )

    async def cancel_order(
        self,
        order_id: str,
        symbol: str | None = None,
        params: dict | None = None,
    ) -> dict:
        return await asyncio.to_thread(self._sync.cancel_order, order_id, symbol, params)


class Mfp(Exchange):
    """MyFundedPerps exchange implementation for Freqtrade."""

    _ft_has_futures = {
        "stoploss_on_exchange": True,
        "stop_price_param": "stopPrice",
        "stop_price_prop": "stopPrice",
        "stoploss_order_types": {"market": "stop_market"},
        "stoploss_blocks_assets": True,
    }

    def _get_stop_order_type(self, user_order_type: str) -> tuple[str, str]:
        if str(user_order_type).lower() != "market":
            raise OperationalException(
                "MFP stoploss-on-exchange supports stop-market protection only. "
                "Use stoploss='market'; reduce-only stop-limit protection must be "
                "managed through MFP's position exit-order batch endpoint."
            )
        return "stop_market", "market"

    # MFP supports one-way/net positions with either cross or isolated margin.
    # It does not support hedge mode (simultaneous long and short per market).
    _supported_trading_mode_margin_pairs = [
        (
            __import__("freqtrade.enums", fromlist=["TradingMode"]).TradingMode.FUTURES,
            margin_mode,
        )
        for margin_mode in (
            __import__("freqtrade.enums", fromlist=["MarginMode"]).MarginMode.CROSS,
            __import__("freqtrade.enums", fromlist=["MarginMode"]).MarginMode.ISOLATED,
        )
    ]

    def _init_ccxt(
        self, exchange_config: dict[str, Any], sync: bool, ccxt_kwargs: dict[str, Any]
    ) -> Any:
        # Bypass CCXT's exchange registry: MFP is not a CCXT venue.
        if sync:
            return _MfpCcxtSurface(self._config)
        return _MfpAsyncSurface(self._config)

    def set_position_exit_orders(
        self,
        position_id: str,
        expected_position_size: float,
        expected_orders: list[dict],
        operations: list[dict],
        idempotency_key: str | None = None,
    ) -> dict:
        """Place/modify/cancel protective TP/SL levels as an atomic OCO batch."""
        api = self._api
        return api.set_position_exit_orders(
            position_id,
            expected_position_size,
            expected_orders,
            operations,
            idempotency_key,
        )

    def set_attached_exits(
        self,
        order_id: str,
        *,
        take_profit_price: float | object | None = ...,
        stop_loss_price: float | object | None = ...,
        replace_overlapping_exits: bool = False,
        idempotency_key: str | None = None,
    ) -> dict:
        """Set or remove TP/SL attached to an eligible MFP working entry."""
        return self._api.set_attached_exits(
            order_id,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            replace_overlapping_exits=replace_overlapping_exits,
            idempotency_key=idempotency_key,
        )

    def _lev_prep(self, pair: str, leverage: float, side: Any, accept_fail: bool = False) -> None:
        # MFP applies leverage atomically as part of POST /v1/orders.
        return

    def close(self) -> None:
        loop: asyncio.AbstractEventLoop | None = getattr(self, "loop", None)
        async_api = getattr(self, "_api_async", None)
        if async_api is not None:
            try:
                close_coro = async_api.close()
                if loop is None or loop.is_closed():
                    asyncio.run(close_coro)
                elif loop.is_running():
                    try:
                        current_loop = asyncio.get_running_loop()
                    except RuntimeError:
                        current_loop = None
                    if current_loop is loop:
                        loop.create_task(close_coro)
                    else:
                        asyncio.run_coroutine_threadsafe(close_coro, loop).result(timeout=10)
                else:
                    loop.run_until_complete(close_coro)
            except Exception:
                logger.debug("Error closing MFP async facade.", exc_info=True)
        sync_api = getattr(self, "_api", None)
        if sync_api is not None:
            try:
                sync_api.client.close()
            except Exception:
                logger.debug("Error closing MFP sync facade.", exc_info=True)
        super().close()

"""Read-only preflight for the dedicated MFP live trading credential.

This script deliberately sends GET requests only. It validates that the
trade-enabled key authenticates and can read the target account, BTC market,
trading policy, current positions and working orders before any live mutation
workflow is introduced.
"""

from __future__ import annotations

import json
import os
import sys
from typing import Any

from freqtrade.exchange.mfp_client import MyFundedPerpsClient


MARKET_ID = "binance|BTCUSDT"
TEST_SIZE = 0.001
TEST_LEVERAGE = 1


def _data(payload: Any) -> Any:
    return payload.get("data") if isinstance(payload, dict) and "data" in payload else payload


def _rows(payload: Any, label: str) -> list[dict[str, Any]]:
    rows = _data(payload)
    if isinstance(rows, dict):
        rows = rows.get(
            "markets",
            rows.get(
                "accounts",
                rows.get("positions", rows.get("orders", rows.get("items", rows.get("results")))),
            ),
        )
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError(f"MFP {label} response must contain an array of objects.")
    return rows


def _number(row: dict[str, Any], key: str) -> float:
    try:
        value = float(row[key])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"MFP market is missing a valid {key}.") from exc
    if value <= 0:
        raise ValueError(f"MFP market {key} must be positive.")
    return value


def main() -> int:
    api_key = os.getenv("MFP_LIVE_TRADING_API_KEY")
    requested_account = os.getenv("MFP_LIVE_ACCOUNT_ID")
    if not api_key or not api_key.startswith("fp_live_"):
        print("ERROR: MFP_LIVE_TRADING_API_KEY must contain an fp_live_ key.", file=sys.stderr)
        return 2

    try:
        with MyFundedPerpsClient(api_key=api_key, account_id=requested_account) as client:
            accounts = _rows(client.get_accounts(), "/v1/accounts")
            if requested_account:
                selected = [a for a in accounts if str(a.get("id")) == requested_account]
            elif len(accounts) == 1:
                selected = accounts
            else:
                raise ValueError(
                    "Set repository variable MFP_LIVE_ACCOUNT_ID to select exactly one account."
                )
            if len(selected) != 1 or not selected[0].get("id"):
                raise ValueError(
                    "The configured live account is not visible to the trading API key."
                )
            account_id = str(selected[0]["id"])

            account = _data(client.get_account(account_id))
            if not isinstance(account, dict):
                raise ValueError("MFP account snapshot must be an object.")
            markets = _rows(client.get_markets(account_id), "/v1/markets")
            matches = [
                m for m in markets if str(m.get("market_id") or m.get("id") or "") == MARKET_ID
            ]
            if len(matches) != 1:
                raise ValueError(
                    "Expected exactly one binance|BTCUSDT market in the account market catalogue."
                )
            market = matches[0]
            if market.get("trading_enabled") is False or market.get("reduce_only") is True:
                raise ValueError("BTCUSDT is not enabled for new trading on this account.")
            size_step = _number(market, "size_step")
            min_size = _number(market, "min_size")
            min_notional = _number(market, "min_notional")
            max_leverage = float(
                market.get("effective_max_leverage", market.get("max_leverage", 0)) or 0
            )
            if (
                TEST_SIZE < min_size
                or abs(TEST_SIZE / size_step - round(TEST_SIZE / size_step)) > 1e-8
            ):
                raise ValueError(
                    "The approved 0.001 BTC test size does not satisfy the market size rules."
                )
            if max_leverage < TEST_LEVERAGE:
                raise ValueError(
                    "The market/account maximum leverage is below the approved 1x test leverage."
                )

            policy = _data(client.get_trading_policy(account_id))
            if not isinstance(policy, (dict, list)):
                raise ValueError("MFP trading policy response is not a supported object/array.")
            positions = _rows(client.get_positions(account_id), "/v1/positions")
            orders_payload = client.get_orders(account_id=account_id, status="working", limit=100)
            orders = _rows(orders_payload, "/v1/orders")
            quote = _data(client.get_quote(MARKET_ID, "buy", TEST_SIZE))
            if not isinstance(quote, dict) or quote.get("mid") is None:
                raise ValueError("MFP sized BTC buy quote did not include a midpoint.")
            if quote.get("fillable") is False:
                raise ValueError("MFP reports the approved BTC test size is not fillable.")
            estimated_notional = float(quote.get("estimated_notional") or 0)
            if estimated_notional and estimated_notional < min_notional:
                raise ValueError("The approved BTC test size is below MFP's minimum notional.")

            report = {
                "verification": "PASS",
                "environment": "live",
                "credential": "trade-enabled key authenticated; GET-only preflight",
                "account_id": account_id,
                "market_id": MARKET_ID,
                "approved_test": {
                    "side": "buy",
                    "size_btc": TEST_SIZE,
                    "leverage": TEST_LEVERAGE,
                    "margin_mode": "isolated",
                },
                "market_rules": {
                    "size_step": size_step,
                    "min_size": min_size,
                    "min_notional": min_notional,
                    "effective_max_leverage": max_leverage,
                    "trading_enabled": market.get("trading_enabled"),
                    "reduce_only": market.get("reduce_only"),
                },
                "quote": {
                    "fillable": quote.get("fillable"),
                    "mid": quote.get("mid"),
                    "estimated_fill_price": quote.get("estimated_fill_price"),
                    "estimated_notional": quote.get("estimated_notional"),
                    "estimated_fee": quote.get("estimated_fee"),
                    "slippage_bps": quote.get("slippage_bps"),
                },
                "existing_positions": len(positions),
                "existing_working_orders": len(orders),
                "policy_read": "success",
                "write_requests_sent": 0,
                "live_order_placed": False,
            }
            print(json.dumps(report, indent=2, sort_keys=True))
            if positions or orders:
                print(
                    "BLOCKED: account has existing positions or working orders; no order was sent.",
                    file=sys.stderr,
                )
                return 3
            return 0
    except Exception as exc:
        print(
            json.dumps(
                {
                    "verification": "FAIL",
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                    "write_requests_sent": 0,
                    "live_order_placed": False,
                },
                indent=2,
            ),
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

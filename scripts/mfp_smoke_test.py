"""Read-only MyFundedPerps connectivity and schema check for GitPro.

Run with MFP_API_KEY set. This script never creates, modifies, or cancels orders.
"""

from __future__ import annotations

import json
import os
import sys

from freqtrade.exchange.mfp_client import MyFundedPerpsClient


def _data(payload):
    return payload.get("data", payload) if isinstance(payload, dict) else payload


def _rows(payload):
    value = _data(payload)
    return value if isinstance(value, list) else []


def main() -> int:
    api_key = os.getenv("MFP_API_KEY") or os.getenv("FP_API_KEY")
    if not api_key:
        print("ERROR: Set MFP_API_KEY (or FP_API_KEY).")
        return 2

    account_id = os.getenv("MFP_ACCOUNT_ID")
    market_id = os.getenv("MFP_MARKET_ID", "binance|BTCUSDT")

    try:
        with MyFundedPerpsClient(api_key=api_key, account_id=account_id) as client:
            info = _data(client.get_api_info())
            accounts = _rows(client.get_accounts())
            selected = account_id or (accounts[0].get("id") if accounts else None)

            # Account-specific catalogue exposes effective leverage and flags.
            markets = _rows(client.get_markets(account_id=selected))
            market = next(
                (item for item in markets if item.get("market_id") == market_id),
                None,
            )
            result = {
                "api_info": info,
                "accounts_count": len(accounts),
                "selected_account_id": selected,
                "markets_count": len(markets),
                "market_id": market_id,
                "market_found": market is not None,
                "market_fields": sorted(market) if market else [],
            }

            if selected:
                account = _data(client.get_account(selected))
                policy = _data(client.get_trading_policy(selected))
                positions = _rows(client.get_positions(selected))
                working_orders = _rows(client.get_orders(account_id=selected, status="working"))
                result.update(
                    {
                        "account_fields": sorted(account) if isinstance(account, dict) else [],
                        "risk_fields": sorted(account.get("risk", {}))
                        if isinstance(account, dict) and isinstance(account.get("risk"), dict)
                        else [],
                        "trading_policy_fields": sorted(policy) if isinstance(policy, dict) else [],
                        "positions_count": len(positions),
                        "working_orders_count": len(working_orders),
                    }
                )

            if market:
                min_size = float(market.get("min_size") or 0.001)
                quote = _data(client.get_quote(market_id, "buy", min_size))
                if not isinstance(quote, dict) or quote.get("mid") is None:
                    raise TypeError("Unexpected market quote response: required mid is missing.")
                result["quote"] = {
                    "fields": sorted(quote),
                    "mid": quote.get("mid"),
                    "fillable": quote.get("fillable"),
                    "estimated_fill_price": quote.get("estimated_fill_price"),
                    "estimated_notional": quote.get("estimated_notional"),
                }
            else:
                result["quote"] = "skipped: selected market was not in the account catalogue"

            print(json.dumps(result, indent=2, default=str))
            return 0
    except Exception as exc:
        # Do not print request headers or the API key.
        print(f"MFP connectivity check failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

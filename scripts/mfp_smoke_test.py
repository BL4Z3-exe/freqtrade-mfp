"""Read-only MyFundedPerps connectivity check for GitPro.

Run with MFP_API_KEY set. This script never creates, modifies, or cancels orders.
"""

from __future__ import annotations

import json
import os
import sys

from freqtrade.exchange.mfp_client import MyFundedPerpsClient


def _data(payload):
    return payload.get("data", payload) if isinstance(payload, dict) else payload


def main() -> int:
    api_key = os.getenv("MFP_API_KEY") or os.getenv("FP_API_KEY")
    if not api_key:
        print("ERROR: Set MFP_API_KEY (or FP_API_KEY).")
        return 2

    account_id = os.getenv("MFP_ACCOUNT_ID")
    market_id = os.getenv("MFP_MARKET_ID", "binance|BTCUSDT")

    try:
        with MyFundedPerpsClient(api_key=api_key, account_id=account_id) as client:
            info = client.get_api_info()
            markets = _data(client.get_markets())
            accounts = _data(client.get_accounts())

            if not isinstance(accounts, list):
                raise TypeError("Unexpected /v1/accounts response shape.")

            selected = account_id
            if not selected and accounts:
                selected = accounts[0].get("id")

            result = {
                "api_info": info,
                "markets_count": len(markets) if isinstance(markets, list) else None,
                "accounts_count": len(accounts),
                "selected_account_id": selected,
                "market_id": market_id,
            }

            if selected:
                result["account"] = _data(client.get_account(selected))
                result["trading_policy"] = _data(client.get_trading_policy(selected))
                result["positions"] = _data(client.get_positions(selected))

            print(json.dumps(result, indent=2, default=str))
            return 0
    except Exception as exc:
        # Do not print request headers or the API key.
        print(f"MFP connectivity check failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

"""Read-only authenticated MFP sandbox position verification.

Requires MFP_API_KEY (an fp_test_ key) and MFP_ACCOUNT_ID.
Never creates, modifies, or cancels trading activity.
"""

from __future__ import annotations

import json
import math
import os
import sys
from typing import Any

from freqtrade.exchange.mfp_client import MyFundedPerpsClient


REQUIRED_POSITION_FIELDS = {
    "id",
    "market_id",
    "side",
    "size",
    "entry_price",
    "leverage",
    "margin_mode",
    "status",
}


def _data(payload: Any) -> Any:
    if isinstance(payload, dict) and "data" in payload:
        return payload["data"]
    return payload


def _rows(payload: Any) -> list[dict[str, Any]]:
    value = _data(payload)
    if not isinstance(value, list):
        raise TypeError("MFP positions response must contain a data array.")
    if any(not isinstance(item, dict) for item in value):
        raise TypeError("MFP positions data array contains a non-object item.")
    return value


def _verify_position_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not rows:
        raise ValueError(
            "Authenticated GET /v1/positions succeeded but returned no open positions. "
            "A real position schema/side/size check requires at least one open sandbox position."
        )

    seen_markets: set[str] = set()
    verified = []
    for index, position in enumerate(rows):
        missing = sorted(REQUIRED_POSITION_FIELDS - position.keys())
        if missing:
            raise ValueError(f"Position row {index} is missing canonical fields: {missing}")

        position_id = str(position["id"])
        market_id = str(position["market_id"])
        side = str(position["side"]).lower()
        status = str(position["status"]).lower()
        margin_mode = str(position["margin_mode"]).lower()
        try:
            size = float(position["size"])
            entry_price = float(position["entry_price"])
            leverage = float(position["leverage"])
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"Position row {index} has invalid size/price/leverage (non-numeric)."
            ) from exc

        if not position_id or not market_id:
            raise ValueError(f"Position row {index} has an empty id or market_id.")
        if side not in {"long", "short"}:
            raise ValueError(f"Position {position_id} has unsupported side {side!r}.")
        if status != "open":
            raise ValueError(f"GET /v1/positions returned non-open status {status!r}.")
        if margin_mode not in {"cross", "isolated"}:
            raise ValueError(f"Position {position_id} has unknown margin_mode {margin_mode!r}.")
        if not all(math.isfinite(value) and value > 0 for value in (size, entry_price, leverage)):
            raise ValueError(f"Position {position_id} has invalid size, entry_price, or leverage.")
        if market_id in seen_markets:
            raise ValueError(
                f"Duplicate open position for market {market_id!r}; MFP is one-way/net-position."
            )
        seen_markets.add(market_id)
        verified.append(
            {
                "id": position_id,
                "market_id": market_id,
                "side": side,
                "size": size,
                "entry_price": entry_price,
                "leverage": leverage,
                "margin_mode": margin_mode,
                "status": status,
                "optional_fields_present": sorted(set(position) - REQUIRED_POSITION_FIELDS),
            }
        )

    return verified


def main() -> int:
    api_key = os.getenv("MFP_API_KEY") or os.getenv("FP_API_KEY")
    account_id = os.getenv("MFP_ACCOUNT_ID")
    if not api_key or not api_key.startswith("fp_test_"):
        print("ERROR: MFP_API_KEY must be an MFP sandbox fp_test_ key.", file=sys.stderr)
        return 2
    if not account_id:
        print("ERROR: MFP_ACCOUNT_ID must identify the sandbox challenge account.", file=sys.stderr)
        return 2

    try:
        with MyFundedPerpsClient(api_key=api_key, account_id=account_id) as client:
            accounts = _data(client.get_accounts())
            if not isinstance(accounts, list):
                raise TypeError("MFP GET /v1/accounts did not return a data array.")
            matching = [
                item
                for item in accounts
                if isinstance(item, dict) and str(item.get("id")) == account_id
            ]
            if not matching:
                raise ValueError(
                    "The authenticated sandbox key cannot see the configured MFP_ACCOUNT_ID."
                )

            raw_positions = client.get_positions(account_id)
            positions = _verify_position_rows(_rows(raw_positions))
            result = {
                "authentication": "success",
                "environment": "sandbox",
                "account_id": account_id,
                "endpoint": "GET /v1/positions",
                "positions_count": len(positions),
                "positions": positions,
                "position_model": "one-way/net-position (MFP API contract)",
                "hedge_mode": False,
                "same_market_duplicate_positions": False,
                "write_requests_sent": 0,
                "verification": "PASS",
            }
            print(json.dumps(result, indent=2, sort_keys=True))
            return 0
    except Exception as exc:
        print(
            json.dumps(
                {
                    "verification": "FAIL",
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                    "write_requests_sent": 0,
                },
                indent=2,
            ),
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

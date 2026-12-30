"""Read-only verification of an MFP live API key.

Used for safe post-trade checks; GET requests only, never order mutations.

This verifier is exercised on gitpro-mfp pushes after repository secrets are loaded.

Accepts only fp_live_ credentials and calls only GET /v1/accounts and
GET /v1/positions. It never submits, modifies, or cancels trading activity.
Re-run after a manually opened position to inspect its canonical fields.
"""

from __future__ import annotations

import json
import os
import sys
from typing import Any

from freqtrade.exchange.mfp_client import MyFundedPerpsClient


def _data(payload: Any) -> Any:
    return payload.get("data") if isinstance(payload, dict) and "data" in payload else payload


def _list(payload: Any, label: str) -> list[dict[str, Any]]:
    rows = _data(payload)
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise TypeError(f"MFP {label} response must contain an array of objects.")
    return rows


def _safe_position(position: dict[str, Any]) -> dict[str, Any]:
    required = {
        "id",
        "market_id",
        "side",
        "size",
        "entry_price",
        "leverage",
        "margin_mode",
        "status",
    }
    missing = sorted(required - position.keys())
    if missing:
        raise ValueError(f"Position response is missing fields: {missing}")
    side = str(position["side"]).lower()
    status = str(position["status"]).lower()
    margin_mode = str(position["margin_mode"]).lower()
    if (
        side not in {"long", "short"}
        or status != "open"
        or margin_mode not in {"cross", "isolated"}
    ):
        raise ValueError("Position response contains an unsupported side/status/margin_mode.")
    try:
        size, entry, leverage = (float(position[k]) for k in ("size", "entry_price", "leverage"))
    except (TypeError, ValueError) as exc:
        raise ValueError("Position size, entry_price and leverage must be numeric.") from exc
    if any(not __import__("math").isfinite(v) or v <= 0 for v in (size, entry, leverage)):
        raise ValueError("Position size, entry_price and leverage must be finite and positive.")
    if not position["id"] or not position["market_id"]:
        raise ValueError("Position id and market_id must be non-empty.")
    return {
        "id": str(position["id"]),
        "market_id": str(position["market_id"]),
        "side": side,
        "size": size,
        "entry_price": entry,
        "leverage": leverage,
        "margin_mode": margin_mode,
        "status": status,
        "optional_fields_present": sorted(position.keys() - required),
    }


def main() -> int:
    api_key = os.getenv("MFP_LIVE_READONLY_API_KEY")
    requested_account = os.getenv("MFP_LIVE_ACCOUNT_ID")
    if not api_key or not api_key.startswith("fp_live_"):
        print("ERROR: MFP_LIVE_READONLY_API_KEY must contain an fp_live_ key.", file=sys.stderr)
        return 2

    try:
        # The client defaults to allow_order_submission=False. This script
        # invokes only its two GET methods below.
        with MyFundedPerpsClient(api_key=api_key) as client:
            accounts = _list(client.get_accounts(), "/v1/accounts")
            if not accounts:
                raise ValueError(
                    "Authentication succeeded but no accounts are visible to this key."
                )
            if requested_account:
                selected = [a for a in accounts if str(a.get("id")) == requested_account]
                if not selected:
                    raise ValueError("MFP_LIVE_ACCOUNT_ID is not visible to this API key.")
            else:
                selected = accounts

            report = []
            for account in selected:
                account_id = str(account.get("id") or "")
                if not account_id:
                    raise ValueError("An account response is missing its id.")
                positions = _list(client.get_positions(account_id), "/v1/positions")
                safe_positions = [_safe_position(p) for p in positions]
                markets = [p["market_id"] for p in safe_positions]
                if len(markets) != len(set(markets)):
                    raise ValueError(f"Duplicate open positions found for account {account_id}.")
                report.append(
                    {
                        "account_id": account_id,
                        "positions_count": len(safe_positions),
                        "positions": safe_positions,
                    }
                )

            print(
                json.dumps(
                    {
                        "authentication": "success",
                        "environment": "live",
                        "access_mode": "read-only verification",
                        "accounts_checked": len(report),
                        "accounts": report,
                        "position_model": "one-way/net-position (MFP API contract)",
                        "hedge_mode": False,
                        "write_requests_sent": 0,
                        "verification": "PASS",
                    },
                    indent=2,
                    sort_keys=True,
                )
            )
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

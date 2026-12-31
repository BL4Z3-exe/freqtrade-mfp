"""One-shot, manually authorized MFP live order lifecycle test.

This opens the approved 0.001 BTC long, verifies the resulting order/position,
then closes only the position created by this run. It never retries a write.
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any
from uuid import uuid4


# Running a file under scripts/ puts scripts/ (not the repository root) on
# sys.path. Add the checkout root explicitly so the local package is importable
# in GitHub Actions and direct invocations, independent of PYTHONPATH.
REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from freqtrade.exchange.mfp_client import MyFundedPerpsClient  # noqa: E402


MARKET_ID = "binance|BTCUSDT"
SIZE = 0.001
LEVERAGE = 1
MARGIN_MODE = "isolated"
CONFIRMATION = "BUY_0.001_BTC_1X_ISOLATED_AND_CLOSE"


def unwrap(value: Any) -> Any:
    return value.get("data") if isinstance(value, dict) and "data" in value else value


def rows(value: Any, label: str) -> list[dict[str, Any]]:
    value = unwrap(value)
    if isinstance(value, dict):
        for key in ("positions", "orders", "items", "results", "accounts", "markets"):
            if isinstance(value.get(key), list):
                value = value[key]
                break
        else:
            value = [value]
    if not isinstance(value, list) or any(not isinstance(x, dict) for x in value):
        raise ValueError(f"Invalid {label} response.")
    return value


def number(value: Any, label: str) -> float:
    result = float(value)
    if result <= 0:
        raise ValueError(f"{label} must be positive.")
    return result


def _order_quantity_evidence(
    order: Any, expected_size: float, expected_position_after: float
) -> bool:
    """Require terminal status, requested quantity, fill price and position evidence."""
    if not isinstance(order, dict):
        return False
    status = str(order.get("status") or "").lower()
    if status not in {"filled", "closed", "completed", "fully_filled"}:
        return False
    raw_amount = order.get(
        "initial_size", order.get("original_size", order.get("amount", order.get("size")))
    )
    raw_filled = order.get("filled_size", order.get("filled", order.get("executed_size")))
    raw_price = order.get(
        "fill_price", order.get("average_price", order.get("average", order.get("avg_fill_price")))
    )
    raw_after = order.get("position_size_after", order.get("positionSizeAfter"))
    if raw_amount is None or raw_filled is None or raw_price is None or raw_after is None:
        return False
    try:
        amount = float(raw_amount)
        filled = float(raw_filled)
        fill_price = float(raw_price)
        position_after = float(raw_after)
    except (TypeError, ValueError, OverflowError):
        return False
    tolerance = max(1e-12, expected_size * 1e-8)
    if not all(map(lambda value: value >= 0 and value < float("inf"), (
        amount, filled, position_after
    ))):
        return False
    if not fill_price > 0 or not fill_price < float("inf"):
        return False
    if abs(amount - expected_size) > tolerance:
        return False
    if abs(position_after - expected_position_after) > tolerance:
        return False
    # Some confirmed MFP terminal responses report filled_size=0 and retain
    # size=initial_size. In that case the independent position snapshot is the
    # execution evidence; a non-zero partial quantity must match exactly.
    return abs(filled - expected_size) <= tolerance or abs(filled) <= tolerance


def _select_account(client: MyFundedPerpsClient, requested_account: str | None) -> str:
    accounts = rows(client.get_accounts(), "accounts")
    selected = (
        [account for account in accounts if str(account.get("id")) == requested_account]
        if requested_account
        else accounts
    )
    if len(selected) != 1 or not selected[0].get("id"):
        raise ValueError("Select exactly one account using MFP_LIVE_ACCOUNT_ID.")
    return str(selected[0]["id"])


def _validate_preflight(
    client: MyFundedPerpsClient, account_id: str, report: dict[str, Any]
) -> tuple[float, float]:
    market_rows = rows(client.get_markets(account_id), "markets")
    markets = [
        market
        for market in market_rows
        if str(market.get("market_id") or market.get("id")) == MARKET_ID
    ]
    if len(markets) != 1:
        raise ValueError("BTCUSDT market is missing or ambiguous.")
    market = markets[0]
    if market.get("trading_enabled") is False or market.get("reduce_only") is True:
        raise ValueError("BTCUSDT is not enabled for opening a position.")
    step = number(market.get("size_step"), "size_step")
    minimum = number(market.get("min_size"), "min_size")
    min_notional = number(market.get("min_notional"), "min_notional")
    max_leverage = number(
        market.get("effective_max_leverage", market.get("max_leverage")),
        "max_leverage",
    )
    if SIZE < minimum or abs(SIZE / step - round(SIZE / step)) > 1e-8:
        raise ValueError("Approved size does not meet market quantity rules.")
    if LEVERAGE > max_leverage:
        raise ValueError("Approved leverage exceeds account-effective market limit.")
    policy = unwrap(client.get_trading_policy(account_id))
    if not isinstance(policy, (dict, list)):
        raise ValueError("Trading policy could not be read.")
    before_positions = rows(client.get_positions(account_id), "positions")
    before_orders = rows(
        client.get_orders(account_id=account_id, status="working", limit=100), "orders"
    )
    if before_positions or before_orders:
        raise ValueError("Account is not clear: existing positions or working orders found.")
    quote = unwrap(client.get_quote(MARKET_ID, "buy", SIZE))
    if not isinstance(quote, dict) or quote.get("fillable") is False:
        raise ValueError("Fresh BTC buy quote is unavailable or not fillable.")
    mid = number(quote.get("mid"), "quote midpoint")
    notional = float(quote.get("estimated_notional") or mid * SIZE)
    if notional < min_notional:
        raise ValueError("Approved test size is below the market minimum notional.")
    report["preflight"] = {
        "quote_mid": mid,
        "estimated_notional": notional,
        "max_leverage": max_leverage,
        "existing_positions": 0,
        "existing_working_orders": 0,
    }
    return step, mid


def _submit_and_confirm(
    client: MyFundedPerpsClient,
    account_id: str,
    client_order_id: str,
    mid: float,
    report: dict[str, Any],
) -> None:
    report["writes_attempted"] += 1
    order_response = client.create_order(
        market_id=MARKET_ID,
        side="buy",
        size=SIZE,
        expected_price=mid,
        leverage=LEVERAGE,
        margin_mode=MARGIN_MODE,
        client_order_id=client_order_id,
        idempotency_key=client_order_id,
        account_id=account_id,
    )
    report["order_submitted"] = True
    order = unwrap(order_response)
    report["order_response"] = order if isinstance(order, dict) else {"response": str(order)}
    order_id = order.get("id") or order.get("order_id") if isinstance(order, dict) else None
    if order_id:
        report["order_id"] = order_id
    final_order: dict[str, Any] | None = order if isinstance(order, dict) else None
    for _ in range(18):
        try:
            current = (
                unwrap(client.get_order(str(order_id)))
                if order_id
                else unwrap(client.get_orders(client_order_id=client_order_id))
            )
            candidates = rows(current, "order lookup")
            matches = [
                item
                for item in candidates
                if str(item.get("client_order_id") or item.get("clientOrderId") or client_order_id)
                == client_order_id
            ]
            if len(matches) == 1:
                final_order = matches[0]
                status = str(final_order.get("status") or "").lower()
                if status in {"filled", "closed", "completed", "fully_filled"}:
                    break
                if status in {"rejected", "canceled", "cancelled", "expired", "failed"}:
                    raise RuntimeError(f"MFP order ended with status {status}.")
        except (ValueError, KeyError):
            pass
        time.sleep(5)
    report["verified_order"] = final_order or {}
    status = str((final_order or {}).get("status") or "").lower()
    if status not in {"filled", "closed", "completed", "fully_filled"}:
        raise RuntimeError(
            "Order fill was not confirmed within 90 seconds. No close was attempted; "
            "check MFP order/position state manually. Do not rerun this workflow."
        )
    report["entry_order_quantity_verified"] = _order_quantity_evidence(
        final_order, SIZE, SIZE
    )
    if not report["entry_order_quantity_verified"]:
        raise RuntimeError(
            "MFP reported a terminal entry, but order quantity/fill-price/position-after "
            "evidence did not prove exactly 0.001 BTC. Reconcile the account manually; "
            "do not rerun this workflow."
        )


def _close_and_verify(
    client: MyFundedPerpsClient,
    account_id: str,
    close_order_id: str,
    step: float,
    report: dict[str, Any],
) -> None:
    positions = rows(client.get_positions(account_id), "positions")
    matching = [
        position
        for position in positions
        if str(position.get("market_id") or "") == MARKET_ID
        and str(position.get("side") or "").lower() == "long"
        and str(position.get("status") or "open").lower() in {"open", "working", "active"}
    ]
    if len(matching) != 1:
        raise RuntimeError(
            "Expected exactly one new BTCUSDT long position. No close was attempted; "
            "inspect the account manually and do not rerun."
        )
    position = matching[0]
    position_id = str(position.get("id") or "")
    position_size = number(position.get("size"), "position size")
    if not position_id or position_size > SIZE + max(step, SIZE * 0.001):
        raise RuntimeError("Position identity/size did not match this test; refusing close.")
    entry_position_exact = abs(position_size - SIZE) <= max(1e-12, SIZE * 1e-8)
    report["entry_position_quantity_verified"] = entry_position_exact
    working = rows(client.get_orders(account_id=account_id, status="working", limit=100), "orders")
    if working:
        raise RuntimeError("Working order remains after fill; refusing automatic close.")
    report["position_before_close"] = {
        "id": position_id,
        "side": "long",
        "size": position_size,
    }
    close_quote = unwrap(client.get_quote(MARKET_ID, "sell", position_size))
    if not isinstance(close_quote, dict) or close_quote.get("fillable") is False:
        raise RuntimeError("Fresh BTC sell quote is unavailable or not fillable; refusing close.")
    close_mid = number(close_quote.get("mid"), "close quote midpoint")
    report["close_quote_mid"] = close_mid
    report["writes_attempted"] += 1
    close_response = client.close_position(
        position_id=position_id,
        expected_price=close_mid,
        idempotency_key=close_order_id,
        client_order_id=close_order_id,
        order_type="market",
    )
    report["close_response"] = unwrap(close_response)
    report["close_order_quantity_verified"] = _order_quantity_evidence(
        report["close_response"], position_size, 0.0
    )
    for _ in range(18):
        remaining = rows(client.get_positions(account_id), "positions")
        if not any(str(item.get("id") or "") == position_id for item in remaining):
            report["position_closed"] = True
            break
        time.sleep(5)
    if not report["position_closed"]:
        raise RuntimeError(
            "Close was submitted but the position remains visible. Reconcile manually; "
            "do not rerun this workflow."
        )
    final_orders = rows(
        client.get_orders(account_id=account_id, status="working", limit=100), "orders"
    )
    if final_orders:
        raise RuntimeError("Position closed, but working orders remain; inspect manually.")
    final_positions = rows(client.get_positions(account_id), "positions")
    report["final_open_positions"] = len(final_positions)
    report["final_working_orders"] = 0
    if final_positions:
        raise RuntimeError("Account is not flat after close; inspect all positions manually.")
    if not report.get("entry_position_quantity_verified"):
        raise RuntimeError(
            "The position was closed, but its entry size did not equal exactly 0.001 BTC."
        )
    if not report.get("close_order_quantity_verified"):
        raise RuntimeError(
            "The account is flat, but close-order quantity/fill evidence was inconsistent."
        )
    report["verification"] = "PASS"


def main() -> int:
    if os.getenv("MFP_LIVE_TEST_CONFIRMATION") != CONFIRMATION:
        raise ValueError("Manual confirmation text does not match; no API calls or writes made.")
    if os.getenv("MFP_LIVE_TEST_APPROVED") != "yes":
        raise ValueError("Live test approval checkbox is not enabled.")
    api_key = os.getenv("MFP_LIVE_TRADING_API_KEY", "")
    if not api_key.startswith("fp_live_"):
        raise ValueError("A live MFP trading key is required.")
    requested_account = os.getenv("MFP_LIVE_ACCOUNT_ID")
    client_order_id = f"gitpro-live-{uuid4().hex[:20]}"
    close_order_id = f"gitpro-close-{uuid4().hex[:20]}"
    report: dict[str, Any] = {
        "market_id": MARKET_ID,
        "side": "buy",
        "size_btc": SIZE,
        "leverage": LEVERAGE,
        "margin_mode": MARGIN_MODE,
        "writes_attempted": 0,
        "order_submitted": False,
        "position_closed": False,
    }
    with MyFundedPerpsClient(
        api_key=api_key, account_id=requested_account, allow_order_submission=True
    ) as client:
        account_id = _select_account(client, requested_account)
        report["account_id"] = account_id
        step, mid = _validate_preflight(client, account_id, report)
        _submit_and_confirm(client, account_id, client_order_id, mid, report)
        _close_and_verify(client, account_id, close_order_id, step, report)
    print(json.dumps(report, indent=2, default=str))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(
            json.dumps(
                {
                    "verification": "FAIL",
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                    "note": (
                        "If any write was submitted, inspect MFP before considering another run."
                    ),
                },
                indent=2,
            ),
            file=sys.stderr,
        )
        raise SystemExit(1)

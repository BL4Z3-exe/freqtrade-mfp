"""MyFundedPerps public REST API client.

This module is the transport foundation for the GitPro MFP exchange adapter.
It intentionally does not place orders unless allow_order_submission=True is
passed explicitly. Use an fp_test_ key and the sandbox host during development.
"""

from __future__ import annotations

import hashlib
import math
import os
import threading
import time
from collections import deque
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, Self
from uuid import uuid4

import ccxt
import httpx


LIVE_API_URL = "https://developers.myfundedperpetuals.com"
SANDBOX_API_URL = "https://sandbox.myfundedperpetuals.com"

# Share account cooldowns across client instances in this process so multiple
# strategies cannot independently bypass the same account's placement spacing.
_ACCOUNT_ORDER_STATE_LOCK = threading.Lock()
_ACCOUNT_ORDER_LOCKS: dict[str, threading.RLock] = {}
_ACCOUNT_ORDER_POLICY: dict[str, tuple[float, dict[str, Any], int]] = {}
_ACCOUNT_LAST_ORDER_ATTEMPT: dict[str, float] = {}

# MFP applies a shared GET quota to each API key across endpoints. Keep local
# clients below the provider's 60/minute ceiling and reserve five requests for
# external tools or another process.
_API_GET_REQUEST_LOCK = threading.Lock()
_API_GET_REQUESTS: dict[str, deque[float]] = {}
_API_GET_REQUEST_LIMIT = 55


class MyFundedPerpsAPIError(ccxt.ExchangeError):
    """Raised when the MyFundedPerps API returns an error."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        code: str | None = None,
        recovery: str | None = None,
        request_id: str | None = None,
        details: Any = None,
        retry_after: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.recovery = recovery
        self.request_id = request_id
        self.details = details
        self.retry_after = retry_after


class MyFundedPerpsClient:
    """Small synchronous client for the documented MyFundedPerps v1 REST API."""

    def __init__(
        self,
        api_key: str | None = None,
        account_id: str | None = None,
        base_url: str | None = None,
        timeout: float = 15.0,
        allow_order_submission: bool = False,
    ) -> None:
        self.api_key = api_key or os.getenv("MFP_API_KEY")
        if not self.api_key:
            raise ValueError("Set MFP_API_KEY or pass api_key.")

        is_test_key = self.api_key.startswith("fp_test_")
        is_live_key = self.api_key.startswith("fp_live_")
        if not (is_test_key or is_live_key):
            raise ValueError("Unrecognized MFP API key prefix; expected fp_test_ or fp_live_.")
        inferred_url = SANDBOX_API_URL if is_test_key else LIVE_API_URL
        selected_url = (base_url or os.getenv("MFP_API_URL") or inferred_url).rstrip("/")
        # Never allow a test key to reach production, or a live key to reach sandbox.
        if selected_url != inferred_url:
            raise ValueError(f"API key environment mismatch: this key must use {inferred_url}.")
        self.base_url = inferred_url
        self.account_id = account_id or os.getenv("MFP_ACCOUNT_ID")
        self.allow_order_submission = allow_order_submission
        self._client = httpx.Client(
            base_url=self.base_url,
            headers={
                "Authorization": f"Bearer {self.api_key}",
                "Accept": "application/json",
                "Content-Type": "application/json",
                "User-Agent": "GitPro-Freqtrade-MFP/0.1",
            },
            timeout=timeout,
        )

    def close(self) -> None:
        """Close the underlying HTTP connection pool."""
        self._client.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _wait_for_get_quota(self) -> None:
        """Coordinate all GET calls made by this API key in this process."""
        key = hashlib.sha256(
            f"{self.base_url}:{self.api_key}".encode("utf-8")
        ).hexdigest()
        while True:
            with _API_GET_REQUEST_LOCK:
                now = time.monotonic()
                requests = _API_GET_REQUESTS.setdefault(key, deque())
                while requests and now - requests[0] >= 60.0:
                    requests.popleft()
                if len(requests) < _API_GET_REQUEST_LIMIT:
                    requests.append(now)
                    return
                delay = max(0.05, 60.0 - (now - requests[0]) + 0.01)
            time.sleep(delay)

    def _send_request_with_get_backoff(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None,
        payload: dict[str, Any] | None,
        headers: dict[str, str],
    ) -> httpx.Response:
        """Retry only rate-limited GETs; never replay any write request."""
        is_get = method.upper() == "GET"
        for attempt in range(3):
            if is_get:
                self._wait_for_get_quota()
            response = self._client.request(
                method, path, params=params, json=payload, headers=headers
            )
            try:
                response.raise_for_status()
            except httpx.HTTPStatusError as exc:
                if is_get and exc.response.status_code == 429 and attempt < 2:
                    retry_after = exc.response.headers.get("Retry-After")
                    try:
                        delay = float(retry_after) if retry_after is not None else 10.0
                    except (TypeError, ValueError, OverflowError):
                        delay = 10.0
                    time.sleep(min(max(delay, 1.0), 30.0))
                    continue
                raise
            return response
        raise RuntimeError("MFP GET retry loop exited unexpectedly.")

    def _request(  # noqa: C901
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        payload: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> Any:
        headers = {}
        if idempotency_key:
            if not 1 <= len(idempotency_key) <= 128 or any(
                ord(char) < 33 or ord(char) > 126 for char in idempotency_key
            ):
                raise ValueError(
                    "Idempotency-Key must be 1-128 printable non-space ASCII characters."
                )
            headers["Idempotency-Key"] = idempotency_key

        try:
            response = self._send_request_with_get_backoff(
                method,
                path,
                params=params,
                payload=payload,
                headers=headers,
            )
        except httpx.HTTPStatusError as exc:
            try:
                body = exc.response.json()
            except ValueError:
                body = {}
            error = body.get("error", {}) if isinstance(body, dict) else {}
            if not isinstance(error, dict):
                error = {}
            message = str(error.get("message") or exc.response.text[:1000])
            code = error.get("code")
            request_id = error.get("request_id") or exc.response.headers.get("X-Request-Id")
            details = error.get("details")
            diagnostic = []
            if code:
                diagnostic.append(f"code={code}")
            if details is not None:
                diagnostic.append(f"details={details!r}")
            if request_id:
                diagnostic.append(f"request_id={request_id}")
            suffix = f" ({'; '.join(diagnostic)})" if diagnostic else ""
            recovery = error.get("recovery")
            if (
                recovery is None
                and method.upper() in {"POST", "PUT", "PATCH", "DELETE"}
                and exc.response.status_code >= 500
            ):
                # A server error after a mutation may have occurred after the
                # write was accepted. Reconcile state; never blindly replay it.
                recovery = "check_status"
            raise MyFundedPerpsAPIError(
                f"MFP API {exc.response.status_code} for {path}: {message}{suffix}",
                status_code=exc.response.status_code,
                code=code,
                recovery=recovery,
                request_id=request_id,
                details=details,
                retry_after=exc.response.headers.get("Retry-After"),
            ) from exc
        except httpx.HTTPError as exc:
            # A transport failure during a write has an unknown outcome. Never
            # silently retry it with a fresh idempotency key.
            recovery = (
                "check_status" if method.upper() in {"POST", "PUT", "PATCH", "DELETE"} else None
            )
            raise MyFundedPerpsAPIError(
                f"MFP transport error for {path}: {exc}",
                recovery=recovery,
            ) from exc

        if not response.content:
            return None
        try:
            return response.json()
        except ValueError as exc:
            raise MyFundedPerpsAPIError(f"MFP returned non-JSON data for {path}") from exc

    def get_api_info(self) -> Any:
        """Return public API metadata."""
        return self._request("GET", "/v1")

    def get_markets(self, account_id: str | None = None) -> Any:
        """Return the selected market catalogue and account-effective leverage."""
        params = (
            {"account_id": account_id or self.account_id}
            if (account_id or self.account_id)
            else None
        )
        return self._request("GET", "/v1/markets", params=params)

    def get_accounts(self) -> Any:
        """List challenge accounts visible to this API key."""
        return self._request("GET", "/v1/accounts")

    def get_account(self, account_id: str | None = None) -> Any:
        """Get one account and its current risk snapshot."""
        target = account_id or self.account_id
        if not target:
            raise ValueError("Set MFP_ACCOUNT_ID or pass account_id.")
        return self._request("GET", f"/v1/accounts/{target}")

    def get_positions(self, account_id: str | None = None) -> Any:
        """List open positions for an account."""
        target = account_id or self.account_id
        if not target:
            raise ValueError("Set MFP_ACCOUNT_ID or pass account_id.")
        return self._request("GET", "/v1/positions", params={"account_id": target})

    def get_quote(self, market_id: str, side: str, size: float) -> Any:
        """Get an authoritative executable quote for a market and order size."""
        if side not in {"buy", "sell"}:
            raise ValueError("side must be 'buy' or 'sell'.")
        if not market_id or not math.isfinite(float(size)) or float(size) <= 0:
            raise ValueError("market_id and a finite positive quote size are required.")
        return self._request(
            "GET",
            f"/v1/markets/{market_id.replace('|', '%7C')}/quote",
            params={"side": side, "size": size},
        )

    def get_orders(
        self,
        account_id: str | None = None,
        client_order_id: str | None = None,
        status: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> Any:
        """List recent orders or recover an order by client_order_id."""
        target = account_id or self.account_id
        if not target and not client_order_id:
            raise ValueError("Set MFP_ACCOUNT_ID or pass account_id/client_order_id.")
        if client_order_id and (status is not None or limit is not None or cursor is not None):
            raise ValueError(
                "MFP client_order_id lookup cannot be combined with status, limit, or cursor."
            )
        if limit is not None and not 1 <= int(limit) <= 100:
            raise ValueError("MFP order page limit must be between 1 and 100.")
        params: dict[str, Any] = {}
        if target:
            params["account_id"] = target
        if client_order_id:
            params["client_order_id"] = client_order_id
        if status:
            params["status"] = status
        if limit is not None:
            params["limit"] = int(limit)
        if cursor:
            params["cursor"] = cursor
        return self._request("GET", "/v1/orders", params=params)

    def get_order(self, order_id: str) -> Any:
        """Fetch one order by its server-assigned MFP order id."""
        return self._request("GET", f"/v1/orders/{order_id}")

    def modify_order(  # noqa: C901  # noqa: C901
        self,
        order_id: str,
        *,
        price: float | None = None,
        size: float | None = None,
        idempotency_key: str | None = None,
        market_category: str | None = None,
    ) -> Any:
        """Edit a working MFP order after reconciling its current state."""
        if not self.allow_order_submission:
            raise RuntimeError("Order modification is disabled until explicitly enabled.")
        if not isinstance(order_id, str) or not order_id.strip():
            raise ValueError("order_id is required.")
        if price is None and size is None:
            raise ValueError("Supply price and/or size to modify.")
        payload: dict[str, float] = {}
        if price is not None:
            payload["price"] = self._positive_exit_value(price, "order price")
        if size is not None:
            payload["size"] = self._positive_exit_value(size, "order size")

        account_id = self.account_id
        if not account_id:
            raise ValueError("MFP_ACCOUNT_ID is required to modify orders.")
        current_response = self.get_order(order_id)
        current = (
            current_response.get("data", current_response)
            if isinstance(current_response, dict)
            else current_response
        )
        if isinstance(current, dict):
            current = current.get("order", current)
        if not isinstance(current, dict) or str(current.get("id") or "") != order_id:
            raise MyFundedPerpsAPIError(
                "MFP direct order lookup did not return the requested order.",
                recovery="manual_reconciliation",
            )
        status = str(current.get("status") or "").lower()
        if status not in {"pending", "working", "resting", "partially_filled", "cancel_requested"}:
            raise MyFundedPerpsAPIError(
                f"MFP order {order_id!r} is not in a modifiable working state ({status!r})."
            )
        order_type = str(current.get("type") or current.get("order_type") or "market").lower()
        if order_type == "chase":
            raise ValueError("MFP chase orders cannot be modified; cancel and replace them.")

        reduce_only = current.get("reduce_only", current.get("reduceOnly", False))
        if not isinstance(reduce_only, bool):
            raise MyFundedPerpsAPIError(
                "MFP order reduce_only flag is malformed; refusing modification."
            )
        market_id = current.get("market_id")
        if not isinstance(market_id, str) or not market_id:
            raise MyFundedPerpsAPIError(
                "MFP order is missing market_id; policy category cannot be verified."
            )
        with self._order_submission_slot(
            account_id,
            opening=not reduce_only,
            market_id=market_id,
            market_category=market_category,
        ) as mark_attempt:
            mark_attempt()
            try:
                return self._request(
                    "PATCH",
                    f"/v1/orders/{order_id}",
                    payload=payload,
                    idempotency_key=idempotency_key or str(uuid4()),
                )
            except MyFundedPerpsAPIError as exc:
                if exc.status_code in {403, 409, 422}:
                    self.invalidate_trading_policy(account_id)
                # A PATCH outcome is not replayed. The caller must fetch the
                # order and compare the effective state before making a new edit.
                if exc.recovery == "check_status":
                    raise MyFundedPerpsAPIError(
                        "MFP order modification outcome is ambiguous. Fetch the order "
                        "before making another edit; no PATCH was replayed.",
                        recovery="manual_reconciliation",
                    ) from exc
                raise

    def get_trading_policy(self, account_id: str | None = None) -> Any:
        """Read the effective account trading rules before sizing or execution."""
        target = account_id or self.account_id
        if not target:
            raise ValueError("Set MFP_ACCOUNT_ID or pass account_id.")
        return self._request("GET", f"/v1/accounts/{target}/trading-policy")

    def invalidate_trading_policy(self, account_id: str | None = None) -> None:
        """Invalidate the advisory policy after a relevant rejection or config change."""
        target = account_id or self.account_id
        if not target:
            return
        state_key = f"{self.base_url}:{target}"
        with _ACCOUNT_ORDER_STATE_LOCK:
            _ACCOUNT_ORDER_POLICY.pop(state_key, None)

    def cache_trading_policy(self, account_id: str, policy: dict[str, Any]) -> None:
        """Cache a policy snapshot received from REST or the account stream."""
        if (
            not account_id
            or not isinstance(policy, dict)
            or not isinstance(policy.get("limits"), dict)
        ):
            raise MyFundedPerpsAPIError(
                "MFP trading-policy snapshot is incomplete; refusing order placement."
            )
        raw_cooldown = policy["limits"].get("order_cooldown_ms", 0)
        try:
            cooldown_ms = int(raw_cooldown or 0)
        except (TypeError, ValueError, OverflowError) as exc:
            raise MyFundedPerpsAPIError(
                "MFP trading policy contains an invalid order_cooldown_ms."
            ) from exc
        if cooldown_ms < 0 or isinstance(raw_cooldown, bool):
            raise MyFundedPerpsAPIError("MFP trading policy contains an invalid order_cooldown_ms.")
        state_key = f"{self.base_url}:{account_id}"
        with _ACCOUNT_ORDER_STATE_LOCK:
            _ACCOUNT_ORDER_POLICY[state_key] = (time.monotonic(), dict(policy), cooldown_ms)

    def refresh_trading_policy(self, account_id: str | None = None) -> Any:
        """Fetch and cache policy on account selection or an explicit refresh."""
        target = account_id or self.account_id
        if not target:
            raise ValueError("Set MFP_ACCOUNT_ID or pass account_id.")
        response = self.get_trading_policy(target)
        policy = response.get("data", response) if isinstance(response, dict) else response
        self.cache_trading_policy(target, policy)
        return response

    @contextmanager
    def _order_submission_slot(  # noqa: C901  # noqa: C901
        self,
        account_id: str,
        *,
        opening: bool,
        market_id: str | None = None,
        market_category: str | None = None,
    ) -> Iterator[Any]:
        """Serialize writes and enforce cached MFP locks, restrictions and cooldown."""
        state_key = f"{self.base_url}:{account_id}"
        with _ACCOUNT_ORDER_STATE_LOCK:
            account_lock = _ACCOUNT_ORDER_LOCKS.setdefault(state_key, threading.RLock())

        with account_lock:
            with _ACCOUNT_ORDER_STATE_LOCK:
                cached = _ACCOUNT_ORDER_POLICY.get(state_key)
            # MFP says policy is event-refreshed, not polled on a timer. Load it
            # once for this selected account and invalidate after relevant 4xx.
            if cached is None:
                self.refresh_trading_policy(account_id)
                with _ACCOUNT_ORDER_STATE_LOCK:
                    cached = _ACCOUNT_ORDER_POLICY.get(state_key)
            if cached is None:
                raise MyFundedPerpsAPIError(
                    "MFP trading policy could not be cached; refusing order placement."
                )
            _, policy, cooldown_ms = cached

            def policy_bool(name: str) -> bool:
                value = policy.get(name, False)
                if not isinstance(value, bool):
                    raise MyFundedPerpsAPIError(
                        f"MFP trading policy field {name!r} is malformed; refusing order."
                    )
                return value

            if policy_bool("manual_trading_blocked"):
                raise MyFundedPerpsAPIError(
                    "MFP trading policy blocks manual trading for this account.",
                    code="manual_trading_blocked",
                )
            if policy_bool("copy_follower_locked"):
                raise MyFundedPerpsAPIError(
                    "MFP copy-trading follower lock blocks manual orders, including exits.",
                    code="copy_follower_locked",
                )
            if opening:
                if (
                    policy_bool("opening_exposure_restricted")
                    or policy.get("restriction") is not None
                ):
                    raise MyFundedPerpsAPIError(
                        "MFP trading policy restricts opening or increasing exposure.",
                        code="opening_exposure_restricted",
                    )
                if policy_bool("copy_scope_blocked"):
                    raise MyFundedPerpsAPIError(
                        "MFP copy-trading group is outside this credential's full account scope.",
                        code="copy_scope_blocked",
                    )

                halt = policy.get("trading_halt")
                if halt is not None:
                    if not isinstance(halt, dict):
                        raise MyFundedPerpsAPIError(
                            "MFP trading-halt policy is malformed; refusing new exposure."
                        )
                    platform_halt = halt.get("platform", False)
                    categories = halt.get("categories", [])
                    if (
                        not isinstance(platform_halt, bool)
                        or not isinstance(categories, list)
                        or any(not isinstance(item, str) for item in categories)
                    ):
                        raise MyFundedPerpsAPIError(
                            "MFP trading-halt policy is malformed; refusing new exposure."
                        )
                    if platform_halt:
                        raise MyFundedPerpsAPIError(
                            "MFP platform-wide trading halt blocks new exposure.",
                            code="trading_halt",
                        )
                    if categories:
                        if not market_category:
                            raise MyFundedPerpsAPIError(
                                "MFP halted market categories cannot be checked because "
                                "the market category is unavailable.",
                                code="trading_halt",
                            )
                        if market_category.casefold() in {item.casefold() for item in categories}:
                            raise MyFundedPerpsAPIError(
                                f"MFP trading halt blocks category {market_category!r}.",
                                code="trading_halt",
                            )

            with _ACCOUNT_ORDER_STATE_LOCK:
                last_attempt = _ACCOUNT_LAST_ORDER_ATTEMPT.get(state_key)
            if last_attempt is not None and cooldown_ms:
                delay = cooldown_ms / 1000.0 - (time.monotonic() - last_attempt)
                if delay > 0:
                    time.sleep(delay)

            def mark_attempt() -> None:
                with _ACCOUNT_ORDER_STATE_LOCK:
                    _ACCOUNT_LAST_ORDER_ATTEMPT[state_key] = time.monotonic()

            yield mark_attempt

    def get_position(self, position_id: str) -> Any:
        """Fetch one position by its MFP position id."""
        return self._request("GET", f"/v1/positions/{position_id}")

    def close_position(  # noqa: C901  # noqa: C901
        self,
        position_id: str,
        expected_price: float | None,
        size: float | None = None,
        idempotency_key: str | None = None,
        client_order_id: str | None = None,
        order_type: str = "market",
        order_params: dict[str, Any] | None = None,
    ) -> Any:
        """Close one MFP position with a market, limit, or external conditional order."""
        if not self.allow_order_submission:
            raise RuntimeError("Position changes are disabled until explicitly enabled.")
        if not position_id:
            raise ValueError("position_id is required.")
        if size is not None and (
            isinstance(size, bool)
            or not math.isfinite(float(size))
            or float(size) <= 0
        ):
            raise ValueError("Position close size must be finite and positive.")
        normalized_type = str(order_type or "market").lower()
        if normalized_type not in {"market", "limit", "conditional"}:
            raise ValueError("MFP position closes support market, limit, or conditional orders.")
        options = order_params or {}
        payload: dict[str, Any] = {
            "type": normalized_type,
            "client_order_id": client_order_id or str(uuid4()),
        }
        if size is not None:
            payload["size"] = float(size)

        if normalized_type == "market":
            if (
                expected_price is None
                or isinstance(expected_price, bool)
                or not math.isfinite(float(expected_price))
                or float(expected_price) <= 0
            ):
                raise ValueError(
                    "Market position close expected_price must be finite and positive."
                )
            payload["expected_price"] = float(expected_price)
            slippage = options.get("slippageToleranceBps", options.get("slippage_tolerance_bps"))
            if slippage is not None:
                try:
                    slippage_value = float(slippage)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise ValueError("slippage_tolerance_bps must be finite and positive.") from exc
                if not math.isfinite(slippage_value) or slippage_value <= 0:
                    raise ValueError("slippage_tolerance_bps must be finite and positive.")
                payload["slippage_tolerance_bps"] = slippage_value
        elif normalized_type == "limit":
            raw_limit = options.get("limitPrice", options.get("limit_price", expected_price))
            if raw_limit is None or isinstance(raw_limit, bool):
                raise ValueError("limit close requires a finite positive limit_price.")
            try:
                limit_price = float(raw_limit)
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError("limit close requires a finite positive limit_price.") from exc
            if not math.isfinite(limit_price) or limit_price <= 0:
                raise ValueError("limit close requires a finite positive limit_price.")
            payload["limit_price"] = limit_price
            tif = options.get("timeInForce", options.get("time_in_force"))
            if tif is not None:
                tif = str(tif).lower()
                if tif not in {"gtc", "ioc", "fok", "gtd"}:
                    raise ValueError("time_in_force must be gtc, ioc, fok, or gtd.")
                # Omit GTC; MFP represents it by the absence of time_in_force.
                if tif != "gtc":
                    payload["time_in_force"] = tif
            gtd = options.get("gtdExpiresAt", options.get("gtd_expires_at"))
            if payload.get("time_in_force") == "gtd":
                if gtd is None or isinstance(gtd, bool):
                    raise ValueError("GTD limit close requires a positive gtd_expires_at.")
                try:
                    gtd_value = int(gtd)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise ValueError("GTD limit close requires gtd_expires_at.") from exc
                if gtd_value <= 0:
                    raise ValueError("GTD limit close requires a positive gtd_expires_at.")
                payload["gtd_expires_at"] = gtd_value
            elif gtd is not None:
                raise ValueError("gtd_expires_at requires time_in_force='gtd'.")
        else:
            raw_trigger = options.get("triggerPrice", options.get("trigger_price"))
            if raw_trigger is None or isinstance(raw_trigger, bool):
                raise ValueError("Conditional close requires a positive trigger_price.")
            try:
                trigger_price = float(raw_trigger)
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError("Conditional close requires a positive trigger_price.") from exc
            if not math.isfinite(trigger_price) or trigger_price <= 0:
                raise ValueError("Conditional close requires a positive trigger_price.")
            trigger_market_id = options.get("triggerMarketId", options.get("trigger_market_id"))
            trigger_direction = options.get("triggerDirection", options.get("trigger_direction"))
            if not isinstance(trigger_market_id, str) or not trigger_market_id.strip():
                raise ValueError("Conditional close requires trigger_market_id.")
            if not isinstance(trigger_direction, str) or not trigger_direction.strip():
                raise ValueError("Conditional close requires trigger_direction.")
            payload.update(
                {
                    "trigger_price": trigger_price,
                    "trigger_market_id": trigger_market_id,
                    "trigger_direction": trigger_direction,
                }
            )

        account_id = self.account_id
        if not account_id:
            raise ValueError("MFP_ACCOUNT_ID is required to enforce account trading policy.")
        stable_client_order_id = str(payload["client_order_id"])
        with self._order_submission_slot(
            account_id,
            opening=False,
            market_id=options.get("marketId", options.get("market_id")),
            market_category=options.get("marketCategory", options.get("market_category")),
        ) as mark_attempt:
            mark_attempt()
            try:
                return self._request(
                    "POST",
                    f"/v1/positions/{position_id}/close",
                    payload=payload,
                    idempotency_key=idempotency_key or str(uuid4()),
                )
            except MyFundedPerpsAPIError as exc:
                if exc.status_code in {403, 409, 422}:
                    self.invalidate_trading_policy(account_id)
                if exc.recovery != "check_status":
                    raise
                # The close endpoint creates an order. Recover it by the stable
                # client id instead of ever repeating a possibly accepted close.
                try:
                    recovered = self.get_orders(client_order_id=stable_client_order_id)
                except MyFundedPerpsAPIError as lookup_exc:
                    raise MyFundedPerpsAPIError(
                        "MFP position-close outcome is unknown and read-only order "
                        "reconciliation failed. Manual reconciliation is required.",
                        recovery="manual_reconciliation",
                    ) from lookup_exc
                rows = (
                    recovered.get("data", recovered) if isinstance(recovered, dict) else recovered
                )
                if isinstance(rows, dict):
                    rows = rows.get("orders", rows.get("items", rows.get("results", [rows])))
                matches = (
                    [
                        row
                        for row in rows
                        if isinstance(row, dict)
                        and str(row.get("client_order_id") or row.get("clientOrderId") or "")
                        == stable_client_order_id
                    ]
                    if isinstance(rows, list)
                    else []
                )
                if len(matches) == 1:
                    return {"data": matches[0]}
                raise MyFundedPerpsAPIError(
                    "MFP position-close outcome is unknown; no unique order was found "
                    "by client_order_id. Manual reconciliation is required.",
                    recovery="manual_reconciliation",
                ) from exc

    def set_position_exit_orders(  # noqa: C901  # noqa: C901
        self,
        position_id: str,
        expected_position_size: float,
        expected_orders: list[dict[str, Any]],
        operations: list[dict[str, Any]],
        idempotency_key: str | None = None,
    ) -> Any:
        """Atomically place, modify, or cancel TP/SL legs with MFP snapshot checks."""
        if not self.allow_order_submission:
            raise RuntimeError("Position exit-order changes are disabled.")
        if not isinstance(position_id, str) or not position_id.strip():
            raise ValueError("position_id is required.")
        if isinstance(expected_position_size, bool):
            raise ValueError("expected_position_size must be finite and positive.")
        try:
            position_size = float(expected_position_size)
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError("expected_position_size must be finite and positive.") from exc
        if not math.isfinite(position_size) or position_size <= 0:
            raise ValueError("expected_position_size must be finite and positive.")
        if (
            not isinstance(expected_orders, list)
            or not isinstance(operations, list)
            or not operations
        ):
            raise ValueError("expected_orders and a non-empty operations list are required.")

        normalized_expected: list[dict[str, Any]] = []
        seen_order_ids: set[str] = set()
        for row in expected_orders:
            if not isinstance(row, dict):
                raise ValueError("Every expected exit order must be an object.")
            order_id = row.get("order_id")
            execution_type = str(row.get("execution_type") or "").lower()
            if not isinstance(order_id, str) or not order_id.strip() or order_id in seen_order_ids:
                raise ValueError("expected_orders must contain unique non-empty order_id values.")
            if execution_type not in {"market", "limit"}:
                raise ValueError("Expected exit execution_type must be market or limit.")
            seen_order_ids.add(order_id)
            normalized_expected.append(
                {
                    "order_id": order_id,
                    "execution_type": execution_type,
                    "price": self._positive_exit_value(row.get("price"), "expected exit price"),
                    "size": self._positive_exit_value(row.get("size"), "expected exit size"),
                }
            )

        normalized_operations: list[dict[str, Any]] = []
        for index, operation in enumerate(operations):
            if not isinstance(operation, dict):
                raise ValueError(f"Exit operation {index} must be an object.")
            kind = str(operation.get("kind") or "").lower()
            if kind == "place":
                group = str(operation.get("group") or "").lower()
                execution_type = str(operation.get("execution_type") or "").lower()
                if group not in {"tp", "sl"} or execution_type not in {"market", "limit"}:
                    raise ValueError(
                        "Place operations require group tp/sl and execution_type market/limit."
                    )
                item: dict[str, Any] = {
                    "kind": "place",
                    "group": group,
                    "execution_type": execution_type,
                    "price": self._positive_exit_value(operation.get("price"), "exit price"),
                    "size": self._positive_exit_value(operation.get("size"), "exit size"),
                }
                if "oco_pair_with_operation_index" in operation:
                    pair_index = operation["oco_pair_with_operation_index"]
                    if isinstance(pair_index, bool) or not isinstance(pair_index, int):
                        raise ValueError("oco_pair_with_operation_index must be an integer.")
                    if pair_index < 0 or pair_index >= len(operations) or pair_index == index:
                        raise ValueError(
                            "oco_pair_with_operation_index is outside the operations list."
                        )
                    item["oco_pair_with_operation_index"] = pair_index
                trail = operation.get("trail")
                if trail is not None:
                    if not isinstance(trail, dict) or trail.get("unit") not in {"percent", "price"}:
                        raise ValueError("trail must contain unit='percent' or unit='price'.")
                    trail_value = self._positive_exit_value(trail.get("value"), "trail value")
                    if trail["unit"] == "percent" and (
                        not 0.1 <= trail_value <= 20
                        or not math.isclose(
                            trail_value * 100, round(trail_value * 100), abs_tol=1e-8
                        )
                    ):
                        raise ValueError(
                            "Percent trailing-stop distance must be between 0.10 and 20 "
                            "with at most two decimal places."
                        )
                    item["trail"] = {"unit": trail["unit"], "value": trail_value}
                normalized_operations.append(item)
            elif kind == "modify":
                order_id = operation.get("order_id")
                if not isinstance(order_id, str) or order_id not in seen_order_ids:
                    raise ValueError(
                        "Modify operations must reference an order in expected_orders."
                    )
                item = {"kind": "modify", "order_id": order_id}
                for field in ("price", "size"):
                    if field in operation:
                        item[field] = self._positive_exit_value(
                            operation[field], f"modified exit {field}"
                        )
                if len(item) == 2:
                    raise ValueError("Modify operations must change price, size, or both.")
                normalized_operations.append(item)
            elif kind == "cancel":
                order_id = operation.get("order_id")
                if not isinstance(order_id, str) or order_id not in seen_order_ids:
                    raise ValueError(
                        "Cancel operations must reference an order in expected_orders."
                    )
                normalized_operations.append({"kind": "cancel", "order_id": order_id})
            else:
                raise ValueError(f"Unsupported MFP exit operation kind {kind!r}.")

        for operation in normalized_operations:
            pair_index = operation.get("oco_pair_with_operation_index")
            if pair_index is not None:
                paired = normalized_operations[pair_index]
                if paired.get("kind") != "place":
                    raise ValueError("OCO references must point to another place operation.")
                if paired.get("group") == operation.get("group"):
                    raise ValueError("OCO pairs must connect one TP leg and one SL leg.")

        account_id = self.account_id
        if not account_id:
            raise ValueError("MFP_ACCOUNT_ID is required to manage position exits.")
        payload = {
            "expected_position_size": position_size,
            "expected_orders": normalized_expected,
            "operations": normalized_operations,
        }
        with self._order_submission_slot(account_id, opening=False) as mark_attempt:
            mark_attempt()
            try:
                return self._request(
                    "PUT",
                    f"/v1/positions/{position_id}/exit-orders",
                    payload=payload,
                    idempotency_key=idempotency_key or str(uuid4()),
                )
            except MyFundedPerpsAPIError as exc:
                if exc.status_code in {403, 409, 422}:
                    self.invalidate_trading_policy(account_id)
                # In particular, 409 stale_snapshot is never retried. Caller
                # must fetch fresh position and working-order state and rebuild.
                raise

    @staticmethod
    def _positive_exit_value(value: Any, label: str) -> float:
        if isinstance(value, bool):
            raise ValueError(f"{label} must be finite and positive.")
        try:
            result = float(value)
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError(f"{label} must be finite and positive.") from exc
        if not math.isfinite(result) or result <= 0:
            raise ValueError(f"{label} must be finite and positive.")
        return result

    def set_attached_exits(
        self,
        order_id: str,
        *,
        take_profit_price: float | object | None = ...,
        stop_loss_price: float | object | None = ...,
        replace_overlapping_exits: bool = False,
        idempotency_key: str | None = None,
    ) -> Any:
        """Set or remove attached TP/SL legs on an eligible working entry order."""
        if not self.allow_order_submission:
            raise RuntimeError("Attached exit changes are disabled.")
        if not isinstance(order_id, str) or not order_id.strip():
            raise ValueError("order_id is required.")
        if take_profit_price is ... and stop_loss_price is ...:
            raise ValueError("Supply take_profit_price and/or stop_loss_price; null removes a leg.")
        if not isinstance(replace_overlapping_exits, bool):
            raise ValueError("replace_overlapping_exits must be boolean.")
        payload: dict[str, Any] = {"replace_overlapping_exits": replace_overlapping_exits}
        if take_profit_price is not ...:
            payload["take_profit_price"] = (
                None
                if take_profit_price is None
                else self._positive_exit_value(take_profit_price, "take_profit_price")
            )
        if stop_loss_price is not ...:
            payload["stop_loss_price"] = (
                None
                if stop_loss_price is None
                else self._positive_exit_value(stop_loss_price, "stop_loss_price")
            )
        account_id = self.account_id
        if not account_id:
            raise ValueError("MFP_ACCOUNT_ID is required to manage attached exits.")
        with self._order_submission_slot(account_id, opening=False) as mark_attempt:
            mark_attempt()
            try:
                return self._request(
                    "PUT",
                    f"/v1/orders/{order_id}/attached-exits",
                    payload=payload,
                    idempotency_key=idempotency_key or str(uuid4()),
                )
            except MyFundedPerpsAPIError as exc:
                if exc.status_code in {403, 409, 422}:
                    self.invalidate_trading_policy(account_id)
                raise

    def cancel_order(self, order_id: str, idempotency_key: str | None = None) -> Any:
        """Cancel a working order; disabled unless trading is opted in."""
        if not self.allow_order_submission:
            raise RuntimeError("Order changes are disabled until explicitly enabled.")
        return self._request(
            "DELETE",
            f"/v1/orders/{order_id}",
            idempotency_key=idempotency_key or str(uuid4()),
        )

    def _validate_create_order(
        self,
        market_id: str,
        side: str,
        size: float,
        leverage: float,
        expected_price: float | None,
        margin_mode: str,
        client_order_id: str | None,
        account_id: str | None,
    ) -> tuple[str, str]:
        if not self.allow_order_submission:
            raise RuntimeError(
                "Order submission is disabled. Initialize with "
                "allow_order_submission=True only after explicit live-trading "
                "authorization and completion of the live safety checklist."
            )
        target = account_id or self.account_id
        if not target:
            raise ValueError("Set MFP_ACCOUNT_ID or pass account_id.")
        numeric_values = [size, leverage]
        if expected_price is not None:
            numeric_values.append(expected_price)
        if any(isinstance(value, bool) for value in numeric_values):
            raise ValueError(
                "size, leverage, and expected_price must be numeric values, not booleans."
            )
        try:
            numeric_values = [float(value) for value in numeric_values]
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError(
                "size, leverage, and supplied expected_price must be numeric."
            ) from exc
        if not all(math.isfinite(value) and value > 0 for value in numeric_values):
            raise ValueError(
                "size, leverage, and any supplied expected_price must be finite and positive."
            )
        if side not in {"buy", "sell"}:
            raise ValueError("side must be 'buy' or 'sell'.")
        if not market_id:
            raise ValueError("market_id is required.")
        if margin_mode not in {"cross", "isolated"}:
            raise ValueError("margin_mode must be 'cross' or 'isolated'.")
        if client_order_id is not None and (
            not client_order_id
            or len(client_order_id) > 128
            or any(ord(char) < 33 or ord(char) > 126 for char in client_order_id)
        ):
            raise ValueError("client_order_id must be 1-128 printable non-space ASCII characters.")
        return target, client_order_id or str(uuid4())

    def _fresh_expected_price(self, market_id: str, side: str, size: float) -> float:
        quote_response = self.get_quote(market_id, side, size)
        quote = (
            quote_response.get("data", quote_response)
            if isinstance(quote_response, dict)
            else quote_response
        )
        if not isinstance(quote, dict) or quote.get("mid") is None:
            raise MyFundedPerpsAPIError("MFP quote response did not contain the required midpoint.")
        if quote.get("fillable") is False:
            raise MyFundedPerpsAPIError(
                "MFP quote reports fillable=false for this size; refusing order submission."
            )
        try:
            quoted_mid = float(quote["mid"])
        except (TypeError, ValueError) as exc:
            raise MyFundedPerpsAPIError("MFP quote midpoint is not numeric.") from exc
        if not math.isfinite(quoted_mid) or quoted_mid <= 0:
            raise MyFundedPerpsAPIError("MFP quote midpoint must be finite and positive.")
        return quoted_mid

    def _submit_order_with_reconciliation(
        self,
        payload: dict[str, Any],
        client_order_id: str,
        idempotency_key: str | None,
    ) -> Any:
        try:
            return self._request(
                "POST",
                "/v1/orders",
                payload=payload,
                idempotency_key=idempotency_key or str(uuid4()),
            )
        except MyFundedPerpsAPIError as exc:
            if exc.status_code in {403, 409, 422}:
                self.invalidate_trading_policy()
            if exc.recovery != "check_status":
                raise
            try:
                recovered = self.get_orders(client_order_id=client_order_id)
            except MyFundedPerpsAPIError as lookup_exc:
                raise MyFundedPerpsAPIError(
                    "MFP order submission outcome is unknown and read-only "
                    "order reconciliation failed. Manual reconciliation is required.",
                    recovery="manual_reconciliation",
                ) from lookup_exc
            rows = recovered.get("data", recovered) if isinstance(recovered, dict) else recovered
            if isinstance(rows, dict):
                rows = rows.get("orders", rows.get("items", rows.get("results", [rows])))
            if not isinstance(rows, list):
                raise MyFundedPerpsAPIError(
                    "MFP order submission outcome is unknown and client-order lookup was invalid.",
                    recovery="manual_reconciliation",
                ) from exc
            matches = [
                row
                for row in rows
                if isinstance(row, dict)
                and str(row.get("client_order_id") or row.get("clientOrderId") or "")
                == client_order_id
            ]
            if len(matches) == 1:
                return {"data": matches[0]}
            raise MyFundedPerpsAPIError(
                "MFP order submission outcome is unknown; no unique order was found "
                "by client_order_id. Do not retry until the account order history is reconciled.",
                recovery="manual_reconciliation",
            ) from exc

    def create_order(  # noqa: C901  # noqa: C901
        self,
        market_id: str,
        side: str,
        size: float,
        expected_price: float | None,
        leverage: float,
        margin_mode: str = "cross",
        order_type: str = "market",
        client_order_id: str | None = None,
        idempotency_key: str | None = None,
        account_id: str | None = None,
        order_params: dict[str, Any] | None = None,
    ) -> Any:
        """Submit a documented MFP order type after explicit write opt-in."""
        target, stable_client_order_id = self._validate_create_order(
            market_id,
            side,
            size,
            leverage,
            expected_price,
            margin_mode,
            client_order_id,
            account_id,
        )
        normalized_type = str(order_type or "market").lower()
        supported_types = {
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
        if normalized_type not in supported_types:
            raise ValueError(
                f"Unsupported MFP order type {normalized_type!r}; "
                f"expected one of {', '.join(sorted(supported_types))}."
            )
        if order_params is not None and not isinstance(order_params, dict):
            raise ValueError("order_params must be an object.")
        options = order_params or {}

        def option(*names: str) -> Any:
            for name in names:
                if name in options:
                    return options[name]
            return None

        def positive_option(label: str, *names: str) -> float:
            raw = option(*names)
            if isinstance(raw, bool):
                raise ValueError(f"{label} must be numeric, not a boolean.")
            try:
                value = float(raw)
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError(f"{label} must be finite and positive.") from exc
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{label} must be finite and positive.")
            return value

        payload: dict[str, Any] = {
            "account_id": target,
            "market_id": market_id,
            "side": side,
            "size": float(size),
            "leverage": float(leverage),
            "margin_mode": margin_mode,
            "client_order_id": stable_client_order_id,
        }
        if normalized_type != "market":
            payload["type"] = normalized_type

        needs_fresh_quote = normalized_type == "market"
        if normalized_type == "limit":
            if option("limitPrice", "limit_price") is not None:
                payload["limit_price"] = positive_option("limit_price", "limitPrice", "limit_price")
            elif expected_price is not None:
                try:
                    limit_price = float(expected_price)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise ValueError("limit_price must be finite and positive.") from exc
                if not math.isfinite(limit_price) or limit_price <= 0:
                    raise ValueError("limit_price must be finite and positive.")
                payload["limit_price"] = limit_price
            else:
                raise ValueError("limit orders require limit_price.")
        elif normalized_type == "chase":
            payload["chase_offset"] = positive_option("chase_offset", "chaseOffset", "chase_offset")
        elif normalized_type in {"stop_market", "take_market", "take_profit"}:
            payload["trigger_price"] = positive_option(
                "trigger_price", "triggerPrice", "trigger_price", "stopPrice", "stop_price"
            )
        elif normalized_type in {"stop_limit", "take_limit"}:
            payload["trigger_price"] = positive_option(
                "trigger_price", "triggerPrice", "trigger_price"
            )
            payload["limit_price"] = positive_option("limit_price", "limitPrice", "limit_price")
        elif normalized_type == "conditional":
            payload["trigger_price"] = positive_option(
                "trigger_price", "triggerPrice", "trigger_price"
            )
            trigger_market_id = option("triggerMarketId", "trigger_market_id")
            trigger_direction = option("triggerDirection", "trigger_direction")
            if not isinstance(trigger_market_id, str) or not trigger_market_id.strip():
                raise ValueError("conditional orders require trigger_market_id.")
            if trigger_market_id == market_id:
                raise ValueError("conditional trigger_market_id must differ from market_id.")
            if not isinstance(trigger_direction, str) or not trigger_direction.strip():
                raise ValueError("conditional orders require trigger_direction.")
            payload["trigger_market_id"] = trigger_market_id
            payload["trigger_direction"] = trigger_direction

        if normalized_type == "chase":
            chase_cap = option("chaseCapPrice", "chase_cap_price")
            if chase_cap is not None:
                payload["chase_cap_price"] = positive_option(
                    "chase_cap_price", "chaseCapPrice", "chase_cap_price"
                )

        if normalized_type == "limit":
            tif = option("timeInForce", "time_in_force")
            if tif is not None:
                tif = str(tif).lower()
                if tif not in {"gtc", "ioc", "fok", "gtd"}:
                    raise ValueError("time_in_force must be gtc, ioc, fok, or gtd.")
                if tif != "gtc":
                    payload["time_in_force"] = tif
            gtd = option("gtdExpiresAt", "gtd_expires_at")
            if payload.get("time_in_force") == "gtd":
                if isinstance(gtd, bool):
                    raise ValueError(
                        "gtd_expires_at must be a positive Unix millisecond timestamp."
                    )
                try:
                    gtd_value = int(gtd)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise ValueError(
                        "gtd_expires_at must be a positive Unix millisecond timestamp."
                    ) from exc
                if gtd_value <= 0:
                    raise ValueError(
                        "gtd_expires_at must be a positive Unix millisecond timestamp."
                    )
                payload["gtd_expires_at"] = gtd_value
            elif gtd is not None:
                raise ValueError("gtd_expires_at is valid only with time_in_force='gtd'.")
            marketable_ack = option("marketableLimitAcknowledged", "marketable_limit_acknowledged")
            if marketable_ack is not None:
                if not isinstance(marketable_ack, bool):
                    raise ValueError("marketable_limit_acknowledged must be boolean.")
                payload["marketable_limit_acknowledged"] = marketable_ack
        elif option("timeInForce", "time_in_force", "gtdExpiresAt", "gtd_expires_at") is not None:
            raise ValueError(
                "time_in_force and gtd_expires_at are supported only for limit orders."
            )

        if normalized_type == "market":
            slippage = option("slippageToleranceBps", "slippage_tolerance_bps")
            if slippage is not None:
                try:
                    slippage_value = float(slippage)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise ValueError("slippage_tolerance_bps must be finite and positive.") from exc
                if not math.isfinite(slippage_value) or slippage_value <= 0:
                    raise ValueError("slippage_tolerance_bps must be finite and positive.")
                payload["slippage_tolerance_bps"] = slippage_value
        elif option("slippageToleranceBps", "slippage_tolerance_bps") is not None:
            raise ValueError("slippage_tolerance_bps is supported only for market orders.")

        attached_exit_types = {
            "market",
            "limit",
            "stop_market",
            "stop_limit",
            "take_market",
            "take_limit",
        }
        take_profit = option("takeProfitPrice", "take_profit_price")
        stop_loss = option("stopLossPrice", "stop_loss_price")
        stop_loss_trail = option("stopLossTrail", "stop_loss_trail")
        replace_exits = option("replaceOverlappingExits", "replace_overlapping_exits")
        if normalized_type == "chase" and any(
            value is not None for value in (take_profit, stop_loss, stop_loss_trail, replace_exits)
        ):
            raise ValueError("MFP chase orders cannot carry attached TP/SL.")
        if (
            any(
                value is not None
                for value in (take_profit, stop_loss, stop_loss_trail, replace_exits)
            )
            and normalized_type not in attached_exit_types
        ):
            raise ValueError(f"MFP {normalized_type} orders do not support attached TP/SL.")
        if take_profit is not None:
            payload["take_profit_price"] = positive_option(
                "take_profit_price", "takeProfitPrice", "take_profit_price"
            )
        if stop_loss is not None:
            payload["stop_loss_price"] = positive_option(
                "stop_loss_price", "stopLossPrice", "stop_loss_price"
            )
        if stop_loss_trail is not None:
            if not isinstance(stop_loss_trail, dict) or stop_loss_trail.get("unit") not in {
                "percent",
                "price",
            }:
                raise ValueError("stop_loss_trail must contain unit='percent' or unit='price'.")
            raw_trail_value = stop_loss_trail.get("value")
            if raw_trail_value is None or isinstance(raw_trail_value, bool):
                raise ValueError("stop_loss_trail value must be finite and positive.")
            try:
                trail_value = float(raw_trail_value)
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError("stop_loss_trail value must be finite and positive.") from exc
            if not math.isfinite(trail_value) or trail_value <= 0:
                raise ValueError("stop_loss_trail value must be finite and positive.")
            if stop_loss_trail["unit"] == "percent" and (
                trail_value > 20
                or trail_value < 0.1
                or not math.isclose(trail_value * 100, round(trail_value * 100), abs_tol=1e-8)
            ):
                raise ValueError(
                    "Percent trailing-stop distance must be between 0.10 and 20 "
                    "with at most two decimal places."
                )
            payload["stop_loss_trail"] = {"unit": stop_loss_trail["unit"], "value": trail_value}
        if replace_exits is not None:
            if not isinstance(replace_exits, bool):
                raise ValueError("replace_overlapping_exits must be boolean.")
            payload["replace_overlapping_exits"] = replace_exits

        reduce_only = option("reduceOnly", "reduce_only")
        if reduce_only is True and normalized_type in {"stop_limit", "take_limit"}:
            raise ValueError(
                f"Reduce-only {normalized_type} orders must use "
                "set_position_exit_orders with execution_type='limit'."
            )
        if normalized_type == "take_profit":
            if reduce_only is not None and not isinstance(reduce_only, bool):
                raise ValueError("reduce_only must be boolean.")
            if reduce_only is False:
                raise ValueError("take_profit orders must be reduce_only.")
            payload["reduce_only"] = True
        elif reduce_only is not None:
            if not isinstance(reduce_only, bool):
                raise ValueError("reduce_only must be boolean.")
            payload["reduce_only"] = reduce_only

        with self._order_submission_slot(
            target,
            opening=not payload.get("reduce_only", False),
            market_id=market_id,
            market_category=option("marketCategory", "market_category"),
        ) as mark_attempt:
            if needs_fresh_quote:
                payload["expected_price"] = self._fresh_expected_price(market_id, side, size)
            mark_attempt()
            return self._submit_order_with_reconciliation(
                payload, stable_client_order_id, idempotency_key
            )

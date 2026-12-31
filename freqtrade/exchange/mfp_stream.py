"""MyFundedPerps account event stream.

The stream is the authoritative low-polling path for order, fill, position,
and account updates. Consumers must replace cached account state on snapshot
and resync frames, and process subsequent events in sequence order.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import secrets
import time
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import urlencode

import websockets
from websockets.exceptions import ConnectionClosed, WebSocketException


logger = logging.getLogger(__name__)

LIVE_STREAM_URL = "wss://account-stream.myfundedperpetuals.com/v1/stream"
SANDBOX_STREAM_URL = "wss://account-stream.myfundedperpetuals.com/v1/sandbox/stream"


class MyFundedPerpsAccountState:
    """Sequence-checked local mirror of MFP account snapshots and working state."""

    _TERMINAL_ORDER_EVENTS = {"filled", "canceled", "rejected", "expired"}

    def __init__(self) -> None:
        self.accounts: dict[str, dict[str, Any]] = {}
        self.orders: dict[str, dict[str, dict[str, Any]]] = {}
        self.positions: dict[str, dict[str, dict[str, Any]]] = {}
        self.latest_fills: dict[str, dict[str, Any] | None] = {}
        self.snapshot_accounts: set[str] = set()
        self.stream_id: str | None = None
        self.last_seq = 0
        self.last_time: int | None = None
        self.ready = False
        self.stale = True
        self.last_frame_monotonic = 0.0
        self.last_gap: tuple[int, int] | None = None
        self.replay_complete: bool | None = None

    def reset(self) -> None:
        """Drop all cached state before a fresh, non-resumed snapshot."""
        self.accounts.clear()
        self.orders.clear()
        self.positions.clear()
        self.latest_fills.clear()
        self.snapshot_accounts.clear()
        self.last_seq = 0
        self.last_time = None
        self.ready = False
        self.stale = True
        self.last_gap = None
        self.replay_complete = None

    @staticmethod
    def _rows(value: Any, label: str) -> list[dict[str, Any]]:
        if not isinstance(value, list) or any(not isinstance(row, dict) for row in value):
            raise ValueError(f"MFP account-stream {label} snapshot is malformed.")
        return value

    @staticmethod
    def _by_id(rows: list[dict[str, Any]], label: str) -> dict[str, dict[str, Any]]:
        result: dict[str, dict[str, Any]] = {}
        for row in rows:
            row_id = str(row.get("id") or "")
            if not row_id or row_id in result:
                raise ValueError(
                    f"MFP account-stream {label} snapshot has a missing or duplicate id."
                )
            result[row_id] = row
        return result

    def is_fresh(self, max_age: float = 45.0) -> bool:
        return (
            self.ready
            and not self.stale
            and self.last_frame_monotonic > 0
            and time.monotonic() - self.last_frame_monotonic <= max_age
        )

    def account(self, account_id: str) -> dict[str, Any] | None:
        return self.accounts.get(str(account_id))

    def working_orders(self, account_id: str) -> list[dict[str, Any]]:
        return list(self.orders.get(str(account_id), {}).values())

    def open_positions(self, account_id: str) -> list[dict[str, Any]]:
        return list(self.positions.get(str(account_id), {}).values())

    def apply(  # noqa: C901self, frame: dict[str, Any]) -> bool:  # noqa: C901
        """Apply one frame; return False when the cache must not be trusted."""
        if not isinstance(frame, dict):
            self.stale = True
            self.ready = False
            return False
        self.last_frame_monotonic = time.monotonic()
        frame_type = str(frame.get("type") or "").lower()

        if frame_type == "hello":
            stream_id = frame.get("stream_id")
            if isinstance(stream_id, str) and stream_id:
                self.stream_id = stream_id
            if frame.get("resumed") is not True:
                self.reset()
                self.last_frame_monotonic = time.monotonic()
                self.stream_id = stream_id if isinstance(stream_id, str) else self.stream_id
            return True

        if frame_type in {"error", "reconnect"} or frame.get("upstream_connected") is False:
            self.stale = True
            self.ready = False
            return False

        sequence = frame.get("seq")
        if sequence is not None:
            if isinstance(sequence, bool):
                self.stale = True
                self.ready = False
                return False
            try:
                seq = int(sequence)
            except (TypeError, ValueError, OverflowError):
                self.stale = True
                self.ready = False
                return False
            if seq <= 0:
                self.stale = True
                self.ready = False
                return False
            if self.last_seq and seq != self.last_seq + 1:
                self.last_gap = (self.last_seq + 1, seq)
                self.stale = True
                self.ready = False
                return False
            if not self.last_seq and frame_type in {"snapshot", "snapshot_end"} and seq != 1:
                self.last_gap = (1, seq)
                self.stale = True
                self.ready = False
                return False
            self.last_seq = seq
            frame_time = frame.get("time")
            if frame_time is not None:
                try:
                    self.last_time = int(frame_time)
                except (TypeError, ValueError, OverflowError):
                    self.stale = True
                    self.ready = False
                    return False

        if frame_type == "heartbeat":
            return True

        if frame_type == "snapshot":
            account_id = str(frame.get("account_id") or "")
            account = frame.get("account")
            if not account_id or not isinstance(account, dict):
                self.stale = True
                self.ready = False
                return False
            try:
                order_rows = self._rows(frame.get("orders", []), "orders")
                position_rows = self._rows(frame.get("positions", []), "positions")
                orders = self._by_id(order_rows, "orders")
                positions = self._by_id(position_rows, "positions")
            except ValueError:
                self.stale = True
                self.ready = False
                return False
            for row in orders.values():
                if row.get("status") in {"filled", "canceled", "rejected", "expired"}:
                    self.stale = True
                    self.ready = False
                    return False
            for row in positions.values():
                if str(row.get("status") or "open").lower() != "open":
                    self.stale = True
                    self.ready = False
                    return False
            self.accounts[account_id] = account
            self.orders[account_id] = orders
            self.positions[account_id] = positions
            # A valid snapshot is the recovery boundary. Keep ready=False until
            # snapshot_end, but allow that end marker to activate the cache.
            self.stale = False
            latest_fill = frame.get("latest_fill")
            self.latest_fills[account_id] = latest_fill if isinstance(latest_fill, dict) else None
            self.snapshot_accounts.add(account_id)
            return True

        if frame_type == "snapshot_end":
            replay = frame.get("replay")
            if isinstance(replay, dict):
                self.replay_complete = replay.get("complete")
            self.ready = bool(self.snapshot_accounts) and not self.stale
            self.stale = not self.ready
            return self.ready

        account_id = str(frame.get("account_id") or "")
        event = str(frame.get("event") or "").lower()
        if frame_type == "account" and event == "removed":
            self.accounts.pop(account_id, None)
            self.orders.pop(account_id, None)
            self.positions.pop(account_id, None)
            self.latest_fills.pop(account_id, None)
            self.snapshot_accounts.discard(account_id)
            self.stale = True
            self.ready = False
            return False

        if account_id and account_id not in self.snapshot_accounts:
            # Events are guaranteed to follow the account's snapshot.
            self.stale = True
            self.ready = False
            return False

        if frame_type == "account":
            account = frame.get("account")
            if not isinstance(account, dict):
                self.stale = True
                self.ready = False
                return False
            self.accounts[account_id] = account
        elif frame_type == "order":
            order = frame.get("order")
            if not isinstance(order, dict):
                self.stale = True
                self.ready = False
                return False
            order_id = str(order.get("id") or "")
            if not order_id:
                self.stale = True
                self.ready = False
                return False
            if event in self._TERMINAL_ORDER_EVENTS:
                self.orders.setdefault(account_id, {}).pop(order_id, None)
            elif event in {"created", "edited", "triggered", "partially_filled"}:
                self.orders.setdefault(account_id, {})[order_id] = order
            else:
                self.stale = True
                self.ready = False
                return False
        elif frame_type == "position":
            position = frame.get("position")
            if not isinstance(position, dict):
                self.stale = True
                self.ready = False
                return False
            position_id = str(position.get("id") or "")
            if not position_id:
                self.stale = True
                self.ready = False
                return False
            if event == "closed":
                self.positions.setdefault(account_id, {}).pop(position_id, None)
            elif event in {"opened", "changed"}:
                self.positions.setdefault(account_id, {})[position_id] = position
            else:
                self.stale = True
                self.ready = False
                return False
        elif frame_type == "fill":
            fill = frame.get("fill")
            if not isinstance(fill, dict) or not fill.get("id"):
                self.stale = True
                self.ready = False
                return False
            self.latest_fills[account_id] = {
                "id": str(fill.get("id")),
                "settled_at": fill.get("time"),
            }
        elif frame_type in {"price_alert", "notice", "pong"}:
            return True
        else:
            # Unknown sequenced events are not silently accepted as state updates.
            if sequence is not None:
                self.stale = True
                self.ready = False
                return False

        return True


class MyFundedPerpsStream:
    """Reconnectable async consumer for the MFP account WebSocket."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str | None = None,
        reconnect: bool = True,
        max_backoff: float = 30.0,
    ) -> None:
        self.api_key = api_key or os.getenv("MFP_API_KEY")
        if not self.api_key:
            raise ValueError("Set MFP_API_KEY or pass api_key.")
        is_test_key = self.api_key.startswith("fp_test_")
        is_live_key = self.api_key.startswith("fp_live_")
        if not (is_test_key or is_live_key):
            raise ValueError("Unrecognized MFP API key prefix; expected fp_test_ or fp_live_.")
        expected_url = SANDBOX_STREAM_URL if is_test_key else LIVE_STREAM_URL
        if base_url is not None and base_url != expected_url:
            raise ValueError(f"API key environment mismatch: this key must use {expected_url}.")
        self.url = expected_url
        self.reconnect = reconnect
        self.max_backoff = max_backoff
        self._closed = False
        self._socket: Any = None
        self.stream_id: str | None = None
        self.last_seq = 0
        self.last_time: int | None = None

    async def events(  # noqa: C901self) -> AsyncIterator[dict[str, Any]]:  # noqa: C901
        """Yield decoded frames, resuming by sequence after transient disconnects."""
        attempt = 0
        while not self._closed:
            url = self.url
            if self.stream_id and self.last_seq and self.last_time is not None:
                url = f"{url}?{
                    urlencode(
                        {
                            'resume': self.stream_id,
                            'last_seq': self.last_seq,
                            'since': self.last_time,
                        }
                    )
                }"
            try:
                async with websockets.connect(
                    url,
                    additional_headers={"Authorization": f"Bearer {self.api_key}"},
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                    max_queue=256,
                ) as socket:
                    self._socket = socket
                    attempt = 0
                    while not self._closed:
                        try:
                            raw = await asyncio.wait_for(socket.recv(), timeout=45)
                        except TimeoutError as exc:
                            raise WebSocketException(
                                "MFP account stream was silent for 45 seconds."
                            ) from exc
                        try:
                            frame = json.loads(raw)
                        except (TypeError, json.JSONDecodeError):
                            logger.warning("Ignoring malformed MFP stream frame.")
                            continue
                        if not isinstance(frame, dict):
                            continue

                        if frame.get("type") == "hello":
                            new_stream_id = frame.get("stream_id")
                            if isinstance(new_stream_id, str) and new_stream_id:
                                self.stream_id = new_stream_id
                            if frame.get("resumed") is not True:
                                self.last_seq = 0
                                self.last_time = None

                        sequence = frame.get("seq")
                        if sequence is not None:
                            try:
                                self.last_seq = int(sequence)
                            except (TypeError, ValueError, OverflowError):
                                self.last_seq = 0
                            frame_time = frame.get("time")
                            if frame_time is not None:
                                try:
                                    self.last_time = int(frame_time)
                                except (TypeError, ValueError, OverflowError):
                                    self.last_time = None

                        yield frame
                        if (
                            frame.get("type") == "reconnect"
                            or frame.get("upstream_connected") is False
                        ):
                            break
                    self._socket = None
                if not self.reconnect:
                    return
                delay = min(self.max_backoff, 2**attempt) + secrets.SystemRandom().uniform(0, 0.5)
                attempt += 1
                await asyncio.sleep(delay)
            except ConnectionClosed as exc:
                self._socket = None
                if not self.reconnect or self._closed or getattr(exc, "code", None) == 4001:
                    raise
                if getattr(exc, "code", None) == 4008:
                    # Queue overflow: resume is unsafe because the local reader
                    # may have dropped frames. Force a complete fresh snapshot.
                    self.stream_id = None
                    self.last_seq = 0
                    self.last_time = None
                delay = min(self.max_backoff, 2**attempt) + secrets.SystemRandom().uniform(0, 0.5)
                attempt += 1
                logger.warning(
                    "MFP account stream closed (%s); retrying in %.1fs", exc, delay
                )
                await asyncio.sleep(delay)
            except (WebSocketException, OSError) as exc:
                self._socket = None
                if not self.reconnect or self._closed:
                    raise
                delay = min(self.max_backoff, 2**attempt) + secrets.SystemRandom().uniform(0, 0.5)
                attempt += 1
                logger.warning(
                    "MFP account stream disconnected (%s); retrying in %.1fs", exc, delay
                )
                await asyncio.sleep(delay)

    async def reconnect_fresh(self) -> None:
        """Drop resume metadata and reconnect using a complete snapshot."""
        self.stream_id = None
        self.last_seq = 0
        self.last_time = None
        socket = self._socket
        if socket is not None:
            await socket.close()

    def close(self) -> None:
        """Stop reconnecting after the current connection closes."""
        self._closed = True

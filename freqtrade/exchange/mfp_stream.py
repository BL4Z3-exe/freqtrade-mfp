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
from collections.abc import AsyncIterator
from typing import Any

import websockets
from websockets.exceptions import ConnectionClosed, WebSocketException


logger = logging.getLogger(__name__)

LIVE_STREAM_URL = "wss://account-stream.myfundedperpetuals.com/v1/stream"
SANDBOX_STREAM_URL = "wss://account-stream.myfundedperpetuals.com/v1/sandbox/stream"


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

    async def events(self) -> AsyncIterator[dict[str, Any]]:
        """Yield decoded non-heartbeat frames, reconnecting with exponential backoff."""
        attempt = 0
        while not self._closed:
            try:
                async with websockets.connect(
                    self.url,
                    additional_headers={"Authorization": f"Bearer {self.api_key}"},
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                    max_queue=256,
                ) as socket:
                    attempt = 0
                    async for raw in socket:
                        try:
                            frame = json.loads(raw)
                        except (TypeError, json.JSONDecodeError):
                            logger.warning("Ignoring malformed MFP stream frame.")
                            continue
                        if not isinstance(frame, dict):
                            continue
                        if frame.get("type") == "heartbeat":
                            continue
                        yield frame
                if not self.reconnect:
                    return
                # A clean server-side close must not create a tight reconnect loop.
                delay = min(self.max_backoff, 2**attempt) + secrets.SystemRandom().uniform(0, 0.5)
                attempt += 1
                await asyncio.sleep(delay)
            except (ConnectionClosed, WebSocketException, OSError) as exc:
                if not self.reconnect or self._closed:
                    raise
                delay = min(self.max_backoff, 2**attempt) + secrets.SystemRandom().uniform(0, 0.5)
                attempt += 1
                logger.warning(
                    "MFP account stream disconnected (%s); retrying in %.1fs", exc, delay
                )
                await asyncio.sleep(delay)

    def close(self) -> None:
        """Stop reconnecting after the current connection closes."""
        self._closed = True

"""MyFundedPerps public market-data WebSocket client.

Uses the official MFP market-data feed for retained candle replay and live
updates. Provider and coin must come from the MFP market catalogue; never
silently substitute another venue.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import AsyncIterator
from typing import Any

import websockets
from websockets.exceptions import ConnectionClosed, WebSocketException


logger = logging.getLogger(__name__)
MARKET_STREAM_URL = "wss://api-stream.myfundedperpetuals.com/v1/market-data"


class MyFundedPerpsMarketDataError(Exception):
    """Raised for MFP market-data protocol and transport errors."""


class MyFundedPerpsMarketStream:
    """Multiplexed MFP connection for history and live candle updates."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        url: str = MARKET_STREAM_URL,
        request_timeout: float = 30.0,
    ) -> None:
        self.api_key = api_key or os.getenv("MFP_API_KEY") or os.getenv("FP_API_KEY")
        if not self.api_key:
            raise ValueError("Set MFP_API_KEY (or FP_API_KEY) before connecting.")
        if not (
            self.api_key.startswith("fp_test_")
            or self.api_key.startswith("fp_live_")
        ):
            raise ValueError("Unrecognized MFP API key prefix.")
        if url != MARKET_STREAM_URL:
            raise ValueError("MFP market data must use the documented public stream URL.")
        self.url = url
        self.request_timeout = request_timeout
        self._socket: Any = None
        self._reader_task: asyncio.Task[None] | None = None
        self._write_lock = asyncio.Lock()
        self._next_id = 1
        self._pending: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._subscriptions: dict[int, asyncio.Queue[dict[str, Any]]] = {}
        self._subscription_topics: dict[int, str] = {}
        self._closed = False

    async def connect(self) -> None:
        """Open the authenticated, compression-enabled WebSocket connection."""
        if self._socket is not None:
            return
        try:
            self._socket = await websockets.connect(
                self.url,
                additional_headers={"Authorization": f"Bearer {self.api_key}"},
                compression="deflate",
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
                max_queue=256,
            )
        except (OSError, WebSocketException) as exc:
            raise MyFundedPerpsMarketDataError(
                f"Unable to connect to MFP market stream: {exc}"
            ) from exc
        self._closed = False
        self._reader_task = asyncio.create_task(self._reader())

    async def close(self) -> None:
        """Close the socket and fail outstanding requests."""
        self._closed = True
        if self._socket is not None:
            await self._socket.close()
            self._socket = None
        if self._reader_task is not None:
            self._reader_task.cancel()
            try:
                await self._reader_task
            except asyncio.CancelledError:
                pass
            self._reader_task = None
        for future in self._pending.values():
            if not future.done():
                future.set_exception(
                    MyFundedPerpsMarketDataError("MFP market stream closed.")
                )
        self._pending.clear()

    async def __aenter__(self) -> MyFundedPerpsMarketStream:
        await self.connect()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    def _allocate_id(self) -> int:
        request_id = self._next_id
        self._next_id += 1
        return request_id

    async def _send(self, frame: dict[str, Any]) -> None:
        if self._socket is None or self._closed:
            raise MyFundedPerpsMarketDataError("Connect the MFP market stream first.")
        async with self._write_lock:
            await self._socket.send(json.dumps(frame, separators=(",", ":")))

    async def _reader(self) -> None:
        try:
            async for raw in self._socket:
                try:
                    frame = json.loads(raw)
                except (TypeError, json.JSONDecodeError):
                    logger.warning("Ignoring malformed MFP market-data frame.")
                    continue
                if not isinstance(frame, dict):
                    continue
                frame_id = frame.get("id")
                if isinstance(frame_id, int) and frame_id in self._pending:
                    future = self._pending.pop(frame_id)
                    if frame.get("op") == "err":
                        future.set_exception(
                            MyFundedPerpsMarketDataError(str(frame.get("error")))
                        )
                    else:
                        future.set_result(frame)
                    continue
                if frame.get("op") == "draining":
                    for queue in self._subscriptions.values():
                        queue.put_nowait({
                            "op": "stream_error",
                            "error": "MFP is draining this connection; reconnect and resubscribe.",
                        })
                    continue
                if frame.get("op") == "sub_ok" and isinstance(frame_id, int):
                    topic = frame.get("sub")
                    if isinstance(topic, str):
                        self._subscription_topics[frame_id] = topic
                    queue = self._subscriptions.get(frame_id)
                    if queue:
                        queue.put_nowait(frame)
                elif frame.get("op") == "events":
                    topic = frame.get("sub")
                    for sub_id, queue in self._subscriptions.items():
                        if self._subscription_topics.get(sub_id) == topic:
                            queue.put_nowait(frame)
                elif frame.get("op") in {"snapshot_end", "sub_err", "end"}:
                    if isinstance(frame_id, int):
                        queue = self._subscriptions.get(frame_id)
                        if queue:
                            queue.put_nowait(frame)
        except asyncio.CancelledError:
            raise
        except (ConnectionClosed, WebSocketException, OSError) as exc:
            error = MyFundedPerpsMarketDataError(
                f"MFP market stream disconnected: {exc}"
            )
            for future in self._pending.values():
                if not future.done():
                    future.set_exception(error)
            self._pending.clear()
            for queue in self._subscriptions.values():
                queue.put_nowait({"op": "stream_error", "error": str(error)})

    async def _request(
        self, method: str, payload: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        request_id = self._allocate_id()
        future = asyncio.get_running_loop().create_future()
        self._pending[request_id] = future
        frame: dict[str, Any] = {"op": "req", "id": request_id, "method": method}
        if payload is not None:
            frame["payload"] = payload
        try:
            await self._send(frame)
            async with asyncio.timeout(self.request_timeout):
                return await future
        except TimeoutError as exc:
            raise MyFundedPerpsMarketDataError(
                f"MFP market-data request {method} timed out."
            ) from exc
        finally:
            self._pending.pop(request_id, None)

    async def history(
        self,
        provider: str,
        symbol: str,
        interval: str,
        *,
        limit: int = 500,
        start_time: int | None = None,
        end_time: int | None = None,
        price_kind: str = "trade",
    ) -> list[dict[str, Any]]:
        """Fetch retained historical candles; times are Unix milliseconds."""
        if not provider or not symbol or not interval:
            raise ValueError("provider, symbol, and interval are required.")
        if limit < 1:
            raise ValueError("limit must be positive.")
        if price_kind not in {"trade", "mark"}:
            raise ValueError("price_kind must be 'trade' or 'mark'.")
        if start_time is not None and end_time is not None and start_time > end_time:
            raise ValueError("start_time must not be later than end_time.")
        payload: dict[str, Any] = {
            "provider": provider.lower(),
            "symbol": symbol,
            "interval": interval,
            "limit": limit,
            "priceKind": price_kind,
        }
        if start_time is not None:
            payload["startTime"] = start_time
        if end_time is not None:
            payload["endTime"] = end_time
        response = await self._request("candles.history", payload)
        result = response.get("result")
        if not isinstance(result, list):
            raise MyFundedPerpsMarketDataError(
                "MFP candles.history response did not contain a result array."
            )
        return [candle for candle in result if isinstance(candle, dict)]

    async def subscribe_candles(
        self,
        provider: str,
        symbol: str,
        intervals: list[str],
        *,
        history_limit: int = 0,
    ) -> tuple[int, AsyncIterator[dict[str, Any]]]:
        """Subscribe to live candle events, optionally replaying retained bars."""
        if not provider or not symbol or not intervals:
            raise ValueError("provider, symbol, and intervals are required.")
        if history_limit < 0:
            raise ValueError("history_limit cannot be negative.")
        request_id = self._allocate_id()
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._subscriptions[request_id] = queue
        try:
            await self._send(
                {
                    "op": "sub",
                    "id": request_id,
                    "channel": "candles",
                    "payload": {
                        "symbols": [symbol],
                        "providers": [provider.lower()],
                        "intervals": intervals,
                        "historyLimit": history_limit,
                    },
                }
            )
        except Exception:
            self._subscriptions.pop(request_id, None)
            raise

        async def events() -> AsyncIterator[dict[str, Any]]:
            try:
                while True:
                    frame = await queue.get()
                    if frame.get("op") == "stream_error":
                        raise MyFundedPerpsMarketDataError(str(frame.get("error")))
                    if frame.get("op") in {"sub_err", "end"}:
                        raise MyFundedPerpsMarketDataError(str(frame.get("error", frame)))
                    if frame.get("op") == "events":
                        for event in frame.get("events", []):
                            if isinstance(event, dict) and event.get("type") == "candle":
                                yield event
            finally:
                self._subscriptions.pop(request_id, None)
                self._subscription_topics.pop(request_id, None)
                if self._socket is not None and not self._closed:
                    await self._send({"op": "unsub", "id": request_id})

        return request_id, events()

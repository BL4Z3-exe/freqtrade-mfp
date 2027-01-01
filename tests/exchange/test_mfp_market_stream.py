import pytest

from freqtrade.exchange.mfp_market_stream import (
    MARKET_STREAM_URL,
    MyFundedPerpsMarketDataError,
    MyFundedPerpsMarketStream,
)


def test_market_stream_requires_an_api_key(monkeypatch):
    monkeypatch.delenv("MFP_API_KEY", raising=False)
    with pytest.raises(ValueError, match="Set MFP_API_KEY"):
        MyFundedPerpsMarketStream()


@pytest.mark.parametrize("key", ["fp_live_readonly", "fp_test_sandbox"])
def test_market_stream_accepts_read_only_or_test_key(key):
    stream = MyFundedPerpsMarketStream(api_key=key)
    assert stream.url == MARKET_STREAM_URL
    assert stream.api_key == key


def test_market_stream_rejects_unknown_key_prefix():
    with pytest.raises(ValueError, match="valid fp_live_ or fp_test_"):
        MyFundedPerpsMarketStream(api_key="not-a-trading-key")


def test_market_stream_only_accepts_official_endpoint():
    with pytest.raises(ValueError, match="documented public stream URL"):
        MyFundedPerpsMarketStream(api_key="fp_live_example", url="wss://example.invalid/stream")


def test_history_validates_price_kind():
    stream = MyFundedPerpsMarketStream(api_key="fp_live_example")
    with pytest.raises(ValueError, match="price_kind"):
        import asyncio

        asyncio.run(stream.history("binance", "BTCUSDT", "1m", price_kind="index"))


def test_history_validates_time_window():
    stream = MyFundedPerpsMarketStream(api_key="fp_live_example")
    with pytest.raises(ValueError, match="start_time"):
        import asyncio

        asyncio.run(stream.history("binance", "BTCUSDT", "1m", start_time=2000, end_time=1000))


def test_history_validates_limit():
    stream = MyFundedPerpsMarketStream(api_key="fp_live_example")
    with pytest.raises(ValueError, match="limit"):
        import asyncio

        asyncio.run(stream.history("binance", "BTCUSDT", "1m", limit=0))


def test_market_stream_error_type_is_public():
    assert issubclass(MyFundedPerpsMarketDataError, Exception)
    assert MARKET_STREAM_URL.startswith("wss://")


@pytest.mark.asyncio
async def test_connect_sends_required_bearer_authorization(monkeypatch):
    stream = MyFundedPerpsMarketStream(api_key="fp_live_example")
    captured = {}

    class FakeSocket:
        def __aiter__(self):
            async def empty():
                if False:
                    yield ""

            return empty()

        async def close(self):
            return None

    async def fake_connect(url, **kwargs):
        captured["url"] = url
        captured.update(kwargs)
        return FakeSocket()

    monkeypatch.setattr("freqtrade.exchange.mfp_market_stream.websockets.connect", fake_connect)
    await stream.connect()
    await stream.close()
    assert captured["url"] == MARKET_STREAM_URL
    assert captured["additional_headers"] == {"Authorization": "Bearer fp_live_example"}


@pytest.mark.asyncio
async def test_history_requests_share_global_30_per_minute_quota(monkeypatch):
    from freqtrade.exchange import mfp_market_stream as module

    with module._HISTORY_REQUEST_LOCK:
        module._HISTORY_REQUEST_TIMES.clear()
        module._HISTORY_REQUEST_TIMES.extend([100.0 + i * 0.01 for i in range(30)])

    clock = [159.0]
    sleeps = []

    def fake_monotonic():
        return clock[0]

    async def fake_sleep(delay):
        sleeps.append(delay)
        clock[0] += delay

    monkeypatch.setattr(module.time, "monotonic", fake_monotonic)
    monkeypatch.setattr(module.asyncio, "sleep", fake_sleep)
    stream = MyFundedPerpsMarketStream(api_key="fp_test_example")
    await stream._wait_for_history_quota()
    assert len(sleeps) == 1
    assert sleeps[0] >= 0.7
    with module._HISTORY_REQUEST_LOCK:
        assert len(module._HISTORY_REQUEST_TIMES) == 30
        assert module._HISTORY_REQUEST_TIMES[-1] == clock[0]

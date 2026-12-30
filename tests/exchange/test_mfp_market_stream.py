import pytest

from freqtrade.exchange.mfp_market_stream import (
    MARKET_STREAM_URL,
    MyFundedPerpsMarketDataError,
    MyFundedPerpsMarketStream,
)


def test_market_stream_is_public_and_does_not_require_api_key(monkeypatch):
    monkeypatch.delenv("MFP_API_KEY", raising=False)
    monkeypatch.delenv("FP_API_KEY", raising=False)
    stream = MyFundedPerpsMarketStream()
    assert stream.url == MARKET_STREAM_URL


def test_market_stream_ignores_credentials_instead_of_authenticating():
    stream = MyFundedPerpsMarketStream(api_key="not-a-trading-key")
    assert stream.url == MARKET_STREAM_URL


def test_market_stream_only_accepts_official_endpoint():
    with pytest.raises(ValueError, match="documented public stream URL"):
        MyFundedPerpsMarketStream(url="wss://example.invalid/stream")


def test_history_validates_price_kind():
    stream = MyFundedPerpsMarketStream()
    with pytest.raises(ValueError, match="price_kind"):
        import asyncio

        asyncio.run(stream.history("binance", "BTCUSDT", "1m", price_kind="index"))


def test_history_validates_time_window():
    stream = MyFundedPerpsMarketStream()
    with pytest.raises(ValueError, match="start_time"):
        import asyncio

        asyncio.run(stream.history("binance", "BTCUSDT", "1m", start_time=2000, end_time=1000))


def test_history_validates_limit():
    stream = MyFundedPerpsMarketStream()
    with pytest.raises(ValueError, match="limit"):
        import asyncio

        asyncio.run(stream.history("binance", "BTCUSDT", "1m", limit=0))


def test_market_stream_error_type_is_public():
    assert issubclass(MyFundedPerpsMarketDataError, Exception)
    assert MARKET_STREAM_URL.startswith("wss://")


@pytest.mark.asyncio
async def test_connect_never_sends_account_authorization(monkeypatch):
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
    assert "additional_headers" not in captured

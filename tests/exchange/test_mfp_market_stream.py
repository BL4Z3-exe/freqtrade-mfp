import pytest

from freqtrade.exchange.mfp_market_stream import (
    MARKET_STREAM_URL,
    MyFundedPerpsMarketDataError,
    MyFundedPerpsMarketStream,
)


def test_market_stream_requires_mfp_key(monkeypatch):
    monkeypatch.delenv("MFP_API_KEY", raising=False)
    monkeypatch.delenv("FP_API_KEY", raising=False)
    with pytest.raises(ValueError, match="Set MFP_API_KEY"):
        MyFundedPerpsMarketStream(api_key="")


def test_market_stream_rejects_unknown_key_prefix():
    with pytest.raises(ValueError, match="Unrecognized MFP API key prefix"):
        MyFundedPerpsMarketStream(api_key="not-an-mfp-key")


def test_market_stream_only_accepts_official_endpoint():
    with pytest.raises(ValueError, match="documented public stream URL"):
        MyFundedPerpsMarketStream(
            api_key="fp_test_example",
            url="wss://example.invalid/stream",
        )


def test_history_validates_price_kind():
    stream = MyFundedPerpsMarketStream(api_key="fp_test_example")
    with pytest.raises(ValueError, match="price_kind"):
        import asyncio

        asyncio.run(stream.history("binance", "BTCUSDT", "1m", price_kind="index"))


def test_history_validates_time_window():
    stream = MyFundedPerpsMarketStream(api_key="fp_test_example")
    with pytest.raises(ValueError, match="start_time"):
        import asyncio

        asyncio.run(
            stream.history(
                "binance",
                "BTCUSDT",
                "1m",
                start_time=2000,
                end_time=1000,
            )
        )


def test_history_validates_limit():
    stream = MyFundedPerpsMarketStream(api_key="fp_test_example")
    with pytest.raises(ValueError, match="limit"):
        import asyncio

        asyncio.run(stream.history("binance", "BTCUSDT", "1m", limit=0))


def test_market_stream_error_type_is_public():
    assert issubclass(MyFundedPerpsMarketDataError, Exception)
    assert MARKET_STREAM_URL.startswith("wss://")

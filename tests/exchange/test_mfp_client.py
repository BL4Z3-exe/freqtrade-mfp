from unittest.mock import Mock, patch

import pytest

from freqtrade.exchange.mfp_client import (
    LIVE_API_URL,
    SANDBOX_API_URL,
    MyFundedPerpsClient,
)


def _response(payload):
    response = Mock()
    response.content = b'{"data": {}}'
    response.json.return_value = payload
    response.raise_for_status.return_value = None
    return response


def test_test_key_selects_sandbox_host():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        client = MyFundedPerpsClient(api_key="fp_test_example")
        assert client.base_url == SANDBOX_API_URL
        client_cls.assert_called_once()
        client.close()


def test_live_key_selects_live_host():
    with patch("freqtrade.exchange.mfp_client.httpx.Client"):
        client = MyFundedPerpsClient(api_key="fp_live_example")
        assert client.base_url == LIVE_API_URL
        client.close()


def test_order_submission_is_disabled_by_default():
    with patch("freqtrade.exchange.mfp_client.httpx.Client"):
        client = MyFundedPerpsClient(api_key="fp_test_example")
        with pytest.raises(RuntimeError, match="disabled"):
            client.create_order(
                market_id="binance|BTCUSDT",
                side="buy",
                size=0.001,
                expected_price=50000,
                leverage=2,
            )
        client.close()


def test_quote_uses_encoded_market_id_and_data_envelope():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.return_value = _response({"data": {"mid": 50000}})
        client = MyFundedPerpsClient(api_key="fp_test_example")
        result = client.get_quote("binance|BTCUSDT", "buy", 0.001)
        assert result == {"data": {"mid": 50000}}
        args, kwargs = transport.request.call_args
        assert args[0] == "GET"
        assert args[1] == "/v1/markets/binance%7CBTCUSDT/quote"
        assert kwargs["params"] == {"side": "buy", "size": 0.001}
        client.close()


@pytest.mark.parametrize("key,wrong_url", [
    ("fp_test_example", LIVE_API_URL),
    ("fp_live_example", SANDBOX_API_URL),
])
def test_api_key_cannot_be_sent_to_the_other_environment(key, wrong_url):
    with patch("freqtrade.exchange.mfp_client.httpx.Client"):
        with pytest.raises(ValueError, match="environment mismatch"):
            MyFundedPerpsClient(api_key=key, base_url=wrong_url)


def test_unknown_api_key_prefix_is_rejected():
    with patch("freqtrade.exchange.mfp_client.httpx.Client"):
        with pytest.raises(ValueError, match="Unrecognized MFP API key prefix"):
            MyFundedPerpsClient(api_key="not-an-mfp-key")

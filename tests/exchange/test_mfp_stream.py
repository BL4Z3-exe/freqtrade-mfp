import pytest

from freqtrade.exchange.mfp_stream import (
    LIVE_STREAM_URL,
    SANDBOX_STREAM_URL,
    MyFundedPerpsStream,
)


def test_test_key_selects_sandbox_stream():
    stream = MyFundedPerpsStream(api_key="fp_test_example")
    assert stream.url == SANDBOX_STREAM_URL


def test_live_key_selects_live_stream():
    stream = MyFundedPerpsStream(api_key="fp_live_example")
    assert stream.url == LIVE_STREAM_URL


@pytest.mark.parametrize(
    "key,wrong_url",
    [
        ("fp_test_example", LIVE_STREAM_URL),
        ("fp_live_example", SANDBOX_STREAM_URL),
    ],
)
def test_stream_key_cannot_be_sent_to_the_other_environment(key, wrong_url):
    with pytest.raises(ValueError, match="environment mismatch"):
        MyFundedPerpsStream(api_key=key, base_url=wrong_url)


def test_unknown_key_prefix_is_rejected():
    with pytest.raises(ValueError, match="Unrecognized MFP API key prefix"):
        MyFundedPerpsStream(api_key="not-an-mfp-key")

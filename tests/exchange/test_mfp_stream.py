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


def test_account_state_waits_for_complete_snapshot_then_applies_order_and_position_events():
    from freqtrade.exchange.mfp_stream import MyFundedPerpsAccountState

    state = MyFundedPerpsAccountState()
    assert state.apply({"type": "hello", "stream_id": "stream-1", "resumed": False})
    assert state.apply(
        {
            "type": "snapshot",
            "seq": 1,
            "time": 1000,
            "account_id": "account-1",
            "account": {"id": "account-1", "balance": "1000"},
            "orders": [{"id": "order-1", "status": "working"}],
            "positions": [{"id": "position-1", "status": "open", "size": "0.01"}],
            "latest_fill": None,
        }
    )
    assert not state.ready
    assert state.apply({"type": "snapshot_end", "seq": 2, "time": 1001})
    assert state.is_fresh()
    assert state.account("account-1")["balance"] == "1000"
    assert state.working_orders("account-1") == [{"id": "order-1", "status": "working"}]
    assert state.open_positions("account-1") == [
        {"id": "position-1", "status": "open", "size": "0.01"}
    ]

    assert state.apply(
        {
            "type": "order",
            "event": "partially_filled",
            "seq": 3,
            "time": 1002,
            "account_id": "account-1",
            "order": {"id": "order-1", "status": "partially_filled", "filled_size": "0.005"},
        }
    )
    assert state.working_orders("account-1")[0]["filled_size"] == "0.005"
    assert state.apply(
        {
            "type": "position",
            "event": "changed",
            "seq": 4,
            "time": 1003,
            "account_id": "account-1",
            "position": {"id": "position-1", "status": "open", "size": "0.005"},
        }
    )
    assert state.open_positions("account-1")[0]["size"] == "0.005"
    assert state.apply(
        {
            "type": "order",
            "event": "filled",
            "seq": 5,
            "time": 1004,
            "account_id": "account-1",
            "order": {"id": "order-1", "status": "filled"},
        }
    )
    assert state.working_orders("account-1") == []
    assert state.apply(
        {
            "type": "position",
            "event": "closed",
            "seq": 6,
            "time": 1005,
            "account_id": "account-1",
            "position": {"id": "position-1", "status": "closed"},
        }
    )
    assert state.open_positions("account-1") == []


def test_account_state_replaces_complete_snapshot_on_resync():
    from freqtrade.exchange.mfp_stream import MyFundedPerpsAccountState

    state = MyFundedPerpsAccountState()
    state.apply({"type": "hello", "stream_id": "stream-1", "resumed": False})
    state.apply(
        {
            "type": "snapshot",
            "seq": 1,
            "time": 1000,
            "account_id": "account-1",
            "account": {"id": "account-1"},
            "orders": [{"id": "old-order", "status": "working"}],
            "positions": [{"id": "old-position", "status": "open"}],
        }
    )
    state.apply({"type": "snapshot_end", "seq": 2, "time": 1001})
    assert state.is_fresh()

    assert state.apply(
        {
            "type": "snapshot",
            "seq": 3,
            "time": 1002,
            "reason": "resync",
            "account_id": "account-1",
            "account": {"id": "account-1", "balance": "900"},
            "orders": [{"id": "new-order", "status": "working"}],
            "positions": [],
            "latest_fill": {"id": "fill-2", "settled_at": 1002},
        }
    )
    assert state.working_orders("account-1") == [{"id": "new-order", "status": "working"}]
    assert state.open_positions("account-1") == []
    assert state.account("account-1")["balance"] == "900"


def test_account_state_marks_sequence_gap_stale_and_refuses_to_trust_cache():
    from freqtrade.exchange.mfp_stream import MyFundedPerpsAccountState

    state = MyFundedPerpsAccountState()
    state.apply({"type": "hello", "stream_id": "stream-1", "resumed": False})
    state.apply(
        {
            "type": "snapshot",
            "seq": 1,
            "time": 1000,
            "account_id": "account-1",
            "account": {"id": "account-1"},
            "orders": [],
            "positions": [],
        }
    )
    state.apply({"type": "snapshot_end", "seq": 2, "time": 1001})
    assert state.is_fresh()

    assert not state.apply(
        {
            "type": "position",
            "event": "opened",
            "seq": 4,
            "time": 1003,
            "account_id": "account-1",
            "position": {"id": "position-2", "status": "open"},
        }
    )
    assert state.last_gap == (3, 4)
    assert state.stale
    assert not state.is_fresh()
    assert state.open_positions("account-1") == []


def test_account_state_rejects_events_before_snapshot_and_removes_lost_accounts():
    from freqtrade.exchange.mfp_stream import MyFundedPerpsAccountState

    state = MyFundedPerpsAccountState()
    state.apply({"type": "hello", "stream_id": "stream-1", "resumed": False})
    assert not state.apply(
        {
            "type": "position",
            "event": "opened",
            "seq": 1,
            "time": 1000,
            "account_id": "account-1",
            "position": {"id": "position-1"},
        }
    )

    state.reset()
    state.apply({"type": "hello", "stream_id": "stream-2", "resumed": False})
    state.apply(
        {
            "type": "snapshot",
            "seq": 1,
            "time": 1000,
            "account_id": "account-1",
            "account": {"id": "account-1"},
            "orders": [],
            "positions": [],
        }
    )
    state.apply({"type": "snapshot_end", "seq": 2, "time": 1001})
    assert state.is_fresh()
    assert not state.apply(
        {"type": "account", "event": "removed", "seq": 3, "time": 1002, "account_id": "account-1"}
    )
    assert state.account("account-1") is None
    assert not state.is_fresh()

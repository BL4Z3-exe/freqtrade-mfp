from unittest.mock import Mock, patch

import httpx
import pytest

from freqtrade.exchange import mfp_client as mfp_client_module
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


def _policy_response(cooldown_ms=0, **policy_fields):
    return _response(
        {
            "data": {
                "limits": {"order_cooldown_ms": cooldown_ms},
                **policy_fields,
            }
        }
    )


@pytest.fixture(autouse=True)
def reset_account_order_policy_state():
    with mfp_client_module._ACCOUNT_ORDER_STATE_LOCK:
        mfp_client_module._ACCOUNT_ORDER_LOCKS.clear()
        mfp_client_module._ACCOUNT_ORDER_POLICY.clear()
        mfp_client_module._ACCOUNT_LAST_ORDER_ATTEMPT.clear()
    with mfp_client_module._API_GET_REQUEST_LOCK:
        mfp_client_module._API_GET_REQUESTS.clear()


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


@pytest.mark.parametrize(
    "key,wrong_url",
    [
        ("fp_test_example", LIVE_API_URL),
        ("fp_live_example", SANDBOX_API_URL),
    ],
)
def test_api_key_cannot_be_sent_to_the_other_environment(key, wrong_url):
    with patch("freqtrade.exchange.mfp_client.httpx.Client"):
        with pytest.raises(ValueError, match="environment mismatch"):
            MyFundedPerpsClient(api_key=key, base_url=wrong_url)


def test_unknown_api_key_prefix_is_rejected():
    with patch("freqtrade.exchange.mfp_client.httpx.Client"):
        with pytest.raises(ValueError, match="Unrecognized MFP API key prefix"):
            MyFundedPerpsClient(api_key="not-an-mfp-key")


@pytest.mark.parametrize("expected_price", [123, None])
def test_create_order_uses_fresh_quote_midpoint_not_caller_price(expected_price):
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(),
            _response({"data": {"bid": 49999, "ask": 50001, "mid": 50000}}),
            _response({"data": {"id": "order-1"}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        result = client.create_order(
            market_id="binance|BTCUSDT",
            side="buy",
            size=0.001,
            expected_price=expected_price,
            leverage=2,
        )
        assert result == {"data": {"id": "order-1"}}
        policy_call, quote_call, order_call = transport.request.call_args_list
        assert policy_call.args[:2] == ("GET", "/v1/accounts/account-1/trading-policy")
        assert quote_call.args[:2] == (
            "GET",
            "/v1/markets/binance%7CBTCUSDT/quote",
        )
        assert order_call.args[:2] == ("POST", "/v1/orders")
        assert order_call.kwargs["json"]["expected_price"] == 50000
        assert order_call.kwargs["json"] == {
            "account_id": "account-1",
            "market_id": "binance|BTCUSDT",
            "side": "buy",
            "size": 0.001,
            "expected_price": 50000,
            "leverage": 2,
            "margin_mode": "cross",
            "client_order_id": order_call.kwargs["json"]["client_order_id"],
        }
        assert order_call.kwargs["json"]["client_order_id"]
        assert order_call.kwargs["headers"]["Idempotency-Key"]
        client.close()


def test_create_order_refuses_quote_marked_not_fillable():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(),
            _response({"data": {"mid": 50000, "fillable": False}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

        with pytest.raises(MyFundedPerpsAPIError, match="fillable=false"):
            client.create_order(
                market_id="binance|BTCUSDT",
                side="buy",
                size=0.001,
                expected_price=50000,
                leverage=2,
            )
        assert transport.request.call_count == 2
        client.close()


def test_create_order_recovers_ambiguous_post_by_stable_client_order_id():
    import httpx

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        request = httpx.Request("POST", "https://developers.myfundedperpetuals.com/v1/orders")
        transport.request.side_effect = [
            _policy_response(),
            _response({"data": {"mid": 50000, "fillable": True}}),
            httpx.ConnectError("connection dropped after request", request=request),
            _response(
                {
                    "data": [
                        {
                            "id": "mfp-order-77",
                            "client_order_id": "gitpro-order-77",
                            "market_id": "binance|BTCUSDT",
                            "status": "working",
                            "side": "buy",
                            "size": "0.001",
                        }
                    ]
                }
            ),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_live_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        result = client.create_order(
            market_id="binance|BTCUSDT",
            side="buy",
            size=0.001,
            expected_price=None,
            leverage=1,
            client_order_id="gitpro-order-77",
        )
        assert result["data"]["id"] == "mfp-order-77"
        assert transport.request.call_count == 4
        post_call = transport.request.call_args_list[2]
        lookup_call = transport.request.call_args_list[3]
        assert post_call.args[0] == "POST"
        assert post_call.kwargs["json"]["client_order_id"] == "gitpro-order-77"
        assert lookup_call.args[:2] == ("GET", "/v1/orders")
        assert lookup_call.kwargs["params"]["client_order_id"] == "gitpro-order-77"
        client.close()


def test_create_order_does_not_retry_when_ambiguous_order_cannot_be_reconciled():
    import httpx

    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        request = httpx.Request("POST", "https://developers.myfundedperpetuals.com/v1/orders")
        transport.request.side_effect = [
            _policy_response(),
            _response({"data": {"mid": 50000, "fillable": True}}),
            httpx.ConnectError("connection dropped after request", request=request),
            _response({"data": []}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_live_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        with pytest.raises(MyFundedPerpsAPIError, match="outcome is unknown") as exc:
            client.create_order(
                market_id="binance|BTCUSDT",
                side="buy",
                size=0.001,
                expected_price=None,
                leverage=1,
                client_order_id="gitpro-order-missing",
            )
        assert exc.value.recovery == "manual_reconciliation"
        assert transport.request.call_count == 4
        client.close()


def test_api_error_preserves_recovery_metadata_and_retry_after():
    import httpx

    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        request = httpx.Request("GET", "https://sandbox.myfundedperpetuals.com/v1/orders")
        transport.request.return_value = httpx.Response(
            429,
            json={
                "error": {
                    "code": "rate_limited",
                    "message": "Wait before retrying.",
                    "recovery": "retry_later",
                    "request_id": "req-123",
                    "details": [{"field": "query", "issue": "too many requests"}],
                }
            },
            headers={"Retry-After": "30"},
            request=request,
        )
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
        )
        with pytest.raises(MyFundedPerpsAPIError) as exc:
            client.get_orders()
        assert exc.value.status_code == 429
        assert exc.value.code == "rate_limited"
        assert exc.value.recovery == "retry_later"
        assert exc.value.request_id == "req-123"
        assert exc.value.retry_after == "30"
        assert exc.value.details[0]["field"] == "query"
        client.close()


def test_create_order_refuses_quote_without_midpoint():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(),
            _response({"data": {"bid": 49999}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

        with pytest.raises(MyFundedPerpsAPIError, match="midpoint"):
            client.create_order(
                market_id="binance|BTCUSDT",
                side="buy",
                size=0.001,
                expected_price=50000,
                leverage=2,
            )
        assert transport.request.call_count == 2
        client.close()


def test_order_client_id_lookup_rejects_pagination_or_status():
    with patch("freqtrade.exchange.mfp_client.httpx.Client"):
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
        )
        with pytest.raises(ValueError, match="cannot be combined"):
            client.get_orders(client_order_id="intent-1", status="working")
        with pytest.raises(ValueError, match="cannot be combined"):
            client.get_orders(client_order_id="intent-1", limit=50)
        client.close()


def test_quote_rejects_non_positive_size():
    with patch("freqtrade.exchange.mfp_client.httpx.Client"):
        client = MyFundedPerpsClient(api_key="fp_test_example")
        with pytest.raises(ValueError, match="finite positive quote size"):
            client.get_quote("binance|BTCUSDT", "buy", 0)
        client.close()


def test_position_close_rejects_non_positive_size_before_request():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            allow_order_submission=True,
        )
        with pytest.raises(ValueError, match="finite and positive"):
            client.close_position("position-1", expected_price=50000, size=0)
        transport.request.assert_not_called()
        client.close()


def test_direct_order_lookup_uses_order_id_path():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.return_value = _response({"data": {"id": "order-123"}})
        client = MyFundedPerpsClient(api_key="fp_test_example")
        assert client.get_order("order-123") == {"data": {"id": "order-123"}}
        args, kwargs = transport.request.call_args
        assert args == ("GET", "/v1/orders/order-123")
        assert kwargs["params"] is None
        client.close()


def test_markets_request_includes_account_for_effective_leverage():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.return_value = _response({"data": []})
        client = MyFundedPerpsClient(api_key="fp_test_example", account_id="sandbox-account")
        client.get_markets()
        args, kwargs = transport.request.call_args
        assert args[:2] == ("GET", "/v1/markets")
        assert kwargs["params"] == {"account_id": "sandbox-account"}
        client.close()


def test_orders_request_supports_working_status_filter():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.return_value = _response({"data": []})
        client = MyFundedPerpsClient(api_key="fp_test_example", account_id="sandbox-account")
        client.get_orders(status="working")
        args, kwargs = transport.request.call_args
        assert args[:2] == ("GET", "/v1/orders")
        assert kwargs["params"] == {
            "account_id": "sandbox-account",
            "status": "working",
        }
        client.close()


def test_full_position_close_omits_size_and_sends_client_order_id():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(),
            _response({"data": {"id": "close-1"}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        client.close_position(
            "position-1",
            expected_price=50001,
            idempotency_key="close-intent-1",
            client_order_id="close-order-1",
        )
        args, kwargs = transport.request.call_args_list[-1]
        assert args == ("POST", "/v1/positions/position-1/close")
        assert kwargs["json"] == {
            "type": "market",
            "expected_price": 50001.0,
            "client_order_id": "close-order-1",
        }
        assert kwargs["headers"]["Idempotency-Key"] == "close-intent-1"
        client.close()


def test_partial_position_close_includes_only_requested_size():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(),
            _response({"data": {"id": "close-partial"}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        client.close_position(
            "position-1",
            size=0.004,
            expected_price=50001,
            idempotency_key="partial-close-intent",
            client_order_id="partial-close-order",
        )
        args, kwargs = transport.request.call_args_list[-1]
        assert args == ("POST", "/v1/positions/position-1/close")
        assert kwargs["json"] == {
            "type": "market",
            "expected_price": 50001.0,
            "size": 0.004,
            "client_order_id": "partial-close-order",
        }
        assert kwargs["headers"]["Idempotency-Key"] == "partial-close-intent"
        client.close()


def test_position_close_surfaces_api_rejection_without_retry():
    import httpx

    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        response = Mock()
        response.status_code = 400
        response.text = '{"error":{"message":"invalid close request","code":"invalid_request"}}'
        response.headers = {"X-Request-Id": "request-400"}
        response.json.return_value = {
            "error": {"message": "invalid close request", "code": "invalid_request"}
        }
        transport.request.side_effect = [
            _policy_response(),
            httpx.HTTPStatusError("bad request", request=Mock(), response=response),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        with pytest.raises(MyFundedPerpsAPIError) as exc:
            client.close_position("position-1", expected_price=50000, idempotency_key="close-once")
        assert exc.value.status_code == 400
        assert exc.value.code == "invalid_request"
        assert exc.value.request_id == "request-400"
        assert transport.request.call_count == 2
        client.close()


def test_position_close_timeout_is_ambiguous_and_never_retried():
    import httpx

    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(),
            httpx.ReadTimeout("timed out"),
            _response({"data": []}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        with pytest.raises(MyFundedPerpsAPIError) as exc:
            client.close_position("position-1", expected_price=50000, idempotency_key="close-once")
        assert exc.value.recovery == "manual_reconciliation"
        # One policy read, one POST and one read-only lookup; no replay.
        assert transport.request.call_count == 3
        assert transport.request.call_args_list[1].args[:2] == (
            "POST",
            "/v1/positions/position-1/close",
        )
        assert transport.request.call_args_list[2].args[:2] == ("GET", "/v1/orders")
        client.close()


def test_position_close_recovers_ambiguous_post_by_stable_client_order_id():
    import httpx

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        request = httpx.Request(
            "POST", "https://developers.myfundedperpetuals.com/v1/positions/position-1/close"
        )
        transport.request.side_effect = [
            _policy_response(),
            httpx.ConnectError("connection dropped after request", request=request),
            _response(
                {
                    "data": [
                        {
                            "id": "close-order-9",
                            "client_order_id": "gitpro-close-9",
                            "market_id": "binance|BTCUSDT",
                            "status": "filled",
                            "side": "sell",
                            "initial_size": "0.001",
                            "filled_size": "0.001",
                            "size": "0",
                        }
                    ]
                }
            ),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_live_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        result = client.close_position(
            "position-1",
            expected_price=50000,
            client_order_id="gitpro-close-9",
        )
        assert result["data"]["id"] == "close-order-9"
        assert transport.request.call_count == 3
        _, post_call, lookup_call = transport.request.call_args_list
        assert post_call.args[:2] == ("POST", "/v1/positions/position-1/close")
        assert post_call.kwargs["json"]["client_order_id"] == "gitpro-close-9"
        assert lookup_call.args[:2] == ("GET", "/v1/orders")
        assert lookup_call.kwargs["params"]["client_order_id"] == "gitpro-close-9"
        client.close()


def test_mutating_http_5xx_requires_status_reconciliation():
    import httpx

    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        response = Mock()
        response.status_code = 503
        response.text = '{"error":{"message":"temporarily unavailable"}}'
        response.headers = {"X-Request-Id": "mfp-503"}
        response.json.return_value = {"error": {"message": "temporarily unavailable"}}
        transport.request.side_effect = httpx.HTTPStatusError(
            "server error", request=Mock(), response=response
        )
        client = MyFundedPerpsClient(
            api_key="fp_live_example",
            allow_order_submission=True,
        )
        with pytest.raises(MyFundedPerpsAPIError) as exc:
            client.cancel_order("order-503")
        assert exc.value.recovery == "check_status"
        assert transport.request.call_count == 1
        client.close()


def test_mfp_api_errors_follow_ccxt_exchange_error_hierarchy():
    import ccxt

    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    error = MyFundedPerpsAPIError("MFP request failed", status_code=503)
    assert isinstance(error, ccxt.ExchangeError)
    assert error.status_code == 503


def test_limit_order_maps_limit_price_gtd_and_attached_exits_without_market_quote():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(),
            _response({"data": {"id": "limit-1"}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        client.create_order(
            market_id="binance|BTCUSDT",
            side="buy",
            size=0.001,
            expected_price=None,
            leverage=2,
            order_type="limit",
            client_order_id="limit-client-1",
            order_params={
                "limitPrice": 49000,
                "timeInForce": "gtd",
                "gtdExpiresAt": 1798761600000,
                "takeProfitPrice": 51000,
                "stopLossPrice": 48000,
                "replaceOverlappingExits": True,
            },
        )
        assert transport.request.call_count == 2
        method, path = transport.request.call_args.args[:2]
        payload = transport.request.call_args.kwargs["json"]
        assert (method, path) == ("POST", "/v1/orders")
        assert payload == {
            "account_id": "account-1",
            "market_id": "binance|BTCUSDT",
            "side": "buy",
            "size": 0.001,
            "leverage": 2.0,
            "margin_mode": "cross",
            "client_order_id": "limit-client-1",
            "type": "limit",
            "limit_price": 49000.0,
            "time_in_force": "gtd",
            "gtd_expires_at": 1798761600000,
            "take_profit_price": 51000.0,
            "stop_loss_price": 48000.0,
            "replace_overlapping_exits": True,
        }
        client.close()


def test_stop_limit_order_maps_trigger_and_limit_fields():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(),
            _response({"data": {"id": "stop-limit-1"}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        client.create_order(
            market_id="binance|BTCUSDT",
            side="buy",
            size=0.001,
            expected_price=None,
            leverage=1,
            order_type="stop_limit",
            order_params={"triggerPrice": 50000, "limitPrice": 50100},
        )
        payload = transport.request.call_args.kwargs["json"]
        assert payload["type"] == "stop_limit"
        assert payload["trigger_price"] == 50000
        assert payload["limit_price"] == 50100
        assert "expected_price" not in payload
        client.close()


def test_take_profit_order_is_always_reduce_only():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(),
            _response({"data": {"id": "tp-1"}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        client.create_order(
            market_id="binance|BTCUSDT",
            side="sell",
            size=0.001,
            expected_price=None,
            leverage=1,
            order_type="take_profit",
            order_params={"triggerPrice": 51000},
        )
        payload = transport.request.call_args.kwargs["json"]
        assert payload["type"] == "take_profit"
        assert payload["trigger_price"] == 51000
        assert payload["reduce_only"] is True
        client.close()


def test_conditional_order_rejects_same_trigger_and_execution_market_before_write():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        with pytest.raises(ValueError, match="must differ"):
            client.create_order(
                market_id="binance|BTCUSDT",
                side="buy",
                size=0.001,
                expected_price=None,
                leverage=1,
                order_type="conditional",
                order_params={
                    "triggerPrice": 50000,
                    "triggerMarketId": "binance|BTCUSDT",
                    "triggerDirection": "above",
                },
            )
        assert transport.request.call_count == 0
        client.close()


def test_chase_order_rejects_attached_exits_before_write():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        with pytest.raises(ValueError, match="cannot carry attached"):
            client.create_order(
                market_id="binance|BTCUSDT",
                side="buy",
                size=0.001,
                expected_price=None,
                leverage=1,
                order_type="chase",
                order_params={"chaseOffset": 0.25, "takeProfitPrice": 51000},
            )
        assert transport.request.call_count == 0
        client.close()


def test_account_policy_blocks_manual_trading_before_market_quote_or_write():
    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.return_value = _policy_response(manual_trading_blocked=True)
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-policy-blocked",
            allow_order_submission=True,
        )
        with pytest.raises(MyFundedPerpsAPIError, match="blocks manual trading"):
            client.create_order(
                market_id="binance|BTCUSDT",
                side="buy",
                size=0.001,
                expected_price=None,
                leverage=1,
            )
        assert transport.request.call_count == 1
        assert transport.request.call_args.args[:2] == (
            "GET",
            "/v1/accounts/account-policy-blocked/trading-policy",
        )
        client.close()


def test_account_policy_allows_reduce_only_exit_during_opening_restriction():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(opening_exposure_restricted=True),
            _response({"data": {"mid": 50000, "fillable": True}}),
            _response({"data": {"id": "reduce-order-1"}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-restricted",
            allow_order_submission=True,
        )
        client.create_order(
            market_id="binance|BTCUSDT",
            side="sell",
            size=0.001,
            expected_price=None,
            leverage=1,
            order_params={"reduceOnly": True},
        )
        assert transport.request.call_args_list[-1].args[:2] == ("POST", "/v1/orders")
        assert transport.request.call_args_list[-1].kwargs["json"]["reduce_only"] is True
        client.close()


def test_account_order_cooldown_is_shared_and_enforced():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.return_value = _policy_response(cooldown_ms=250)
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-cooldown",
            allow_order_submission=True,
        )
        with patch("freqtrade.exchange.mfp_client.time.sleep") as sleep_mock:
            with client._order_submission_slot("account-cooldown", opening=True) as mark:
                mark()
            with client._order_submission_slot("account-cooldown", opening=True) as mark:
                mark()
        assert sleep_mock.call_count == 1
        assert sleep_mock.call_args.args[0] > 0
        assert transport.request.call_count == 1
        client.close()


def test_invalid_account_order_cooldown_fails_closed():
    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.return_value = _response({"data": {"limits": {"order_cooldown_ms": -1}}})
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-invalid-cooldown",
            allow_order_submission=True,
        )
        with pytest.raises(MyFundedPerpsAPIError, match="invalid order_cooldown_ms"):
            with client._order_submission_slot("account-invalid-cooldown", opening=True):
                pytest.fail("Invalid policy must not permit an order attempt.")
        client.close()


@pytest.mark.parametrize(
    "kwargs,match",
    [
        ({"size": True, "leverage": 1}, "not booleans"),
        ({"size": 0.001, "leverage": False}, "not booleans"),
        ({"size": 0.001, "leverage": 1, "order_params": []}, "order_params must be an object"),
    ],
)
def test_malformed_order_inputs_are_rejected_before_any_api_request(kwargs, match):
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-1",
            allow_order_submission=True,
        )
        params = {
            "market_id": "binance|BTCUSDT",
            "side": "buy",
            "expected_price": None,
        }
        params.update(kwargs)
        with pytest.raises(ValueError, match=match):
            client.create_order(**params)
        assert transport.request.call_count == 0
        client.close()


def test_copy_follower_lock_blocks_manual_entries_and_exits():
    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.return_value = _policy_response(copy_follower_locked=True)
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-copy-follower-locked",
            allow_order_submission=True,
        )
        for opening in (True, False):
            with pytest.raises(MyFundedPerpsAPIError, match="follower lock"):
                with client._order_submission_slot("account-copy-follower-locked", opening=opening):
                    pytest.fail("A locked copy follower must not accept manual orders.")
        assert transport.request.call_count == 1
        client.close()


def test_reduce_only_restriction_blocks_new_exposure_but_allows_exit():
    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.return_value = _policy_response(
            restriction={"reason": "daily loss restriction", "flagged_at": 1000}
        )
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-reduce-only",
            allow_order_submission=True,
        )
        with pytest.raises(MyFundedPerpsAPIError, match="restricts opening"):
            with client._order_submission_slot("account-reduce-only", opening=True):
                pytest.fail("A reduce-only account must not add exposure.")
        with client._order_submission_slot("account-reduce-only", opening=False):
            pass
        assert transport.request.call_count == 1
        client.close()


def test_copy_scope_block_prevents_lead_opening_until_key_scope_is_complete():
    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.return_value = _policy_response(copy_scope_blocked=True)
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-copy-scope",
            allow_order_submission=True,
        )
        with pytest.raises(MyFundedPerpsAPIError, match="full account scope"):
            with client._order_submission_slot("account-copy-scope", opening=True):
                pytest.fail("Incomplete copy-group credential scope must block new exposure.")
        with client._order_submission_slot("account-copy-scope", opening=False):
            pass
        assert transport.request.call_count == 1
        client.close()


@pytest.mark.parametrize(
    "halt,category,allowed",
    [
        ({"platform": True, "categories": []}, "crypto", False),
        ({"platform": False, "categories": ["crypto"]}, "crypto", False),
        ({"platform": False, "categories": ["crypto"]}, "futures", True),
    ],
)
def test_trading_halt_policy_checks_platform_and_market_category(halt, category, allowed):
    from freqtrade.exchange.mfp_client import MyFundedPerpsAPIError

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.return_value = _policy_response(trading_halt=halt)
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id=f"account-halt-{category}-{allowed}",
            allow_order_submission=True,
        )
        if allowed:
            with client._order_submission_slot(
                f"account-halt-{category}-{allowed}",
                opening=True,
                market_id="binance|BTCUSDT",
                market_category=category,
            ):
                pass
        else:
            with pytest.raises(MyFundedPerpsAPIError, match="trading halt"):
                with client._order_submission_slot(
                    f"account-halt-{category}-{allowed}",
                    opening=True,
                    market_id="binance|BTCUSDT",
                    market_category=category,
                ):
                    pytest.fail("A halted market must not accept new exposure.")
        client.close()


def test_policy_cache_is_event_refreshed_not_timer_polled(monkeypatch):
    from freqtrade.exchange import mfp_client as module

    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.return_value = _policy_response(cooldown_ms=0)
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-event-policy",
            allow_order_submission=True,
        )
        clock = [100.0]
        monkeypatch.setattr(module.time, "monotonic", lambda: clock[0])
        with client._order_submission_slot("account-event-policy", opening=True):
            pass
        clock[0] += 86_400
        with client._order_submission_slot("account-event-policy", opening=True):
            pass
        assert transport.request.call_count == 1
        client.invalidate_trading_policy("account-event-policy")
        with client._order_submission_slot("account-event-policy", opening=True):
            pass
        assert transport.request.call_count == 2
        client.close()


def test_position_exit_orders_submit_atomic_oco_batch_with_snapshot_and_idempotency():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(cooldown_ms=0),
            _response({"data": {"position_id": "position-1", "operations": []}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-exits",
            allow_order_submission=True,
        )
        client.set_position_exit_orders(
            "position-1",
            expected_position_size=0.01,
            expected_orders=[],
            operations=[
                {
                    "kind": "place",
                    "group": "tp",
                    "execution_type": "market",
                    "price": 120000,
                    "size": 0.01,
                    "oco_pair_with_operation_index": 1,
                },
                {
                    "kind": "place",
                    "group": "sl",
                    "execution_type": "market",
                    "price": 110000,
                    "size": 0.01,
                    "oco_pair_with_operation_index": 0,
                },
            ],
            idempotency_key="exit-batch-1",
        )
        _, put_call = transport.request.call_args_list
        assert put_call.args[:2] == ("PUT", "/v1/positions/position-1/exit-orders")
        assert put_call.kwargs["headers"] == {"Idempotency-Key": "exit-batch-1"}
        assert put_call.kwargs["json"] == {
            "expected_position_size": 0.01,
            "expected_orders": [],
            "operations": [
                {
                    "kind": "place",
                    "group": "tp",
                    "execution_type": "market",
                    "price": 120000.0,
                    "size": 0.01,
                    "oco_pair_with_operation_index": 1,
                },
                {
                    "kind": "place",
                    "group": "sl",
                    "execution_type": "market",
                    "price": 110000.0,
                    "size": 0.01,
                    "oco_pair_with_operation_index": 0,
                },
            ],
        }
        client.close()


def test_position_exit_orders_validate_snapshot_references_before_write():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-exit-validation",
            allow_order_submission=True,
        )
        with pytest.raises(ValueError, match="reference an order in expected_orders"):
            client.set_position_exit_orders(
                "position-1",
                0.01,
                [],
                [{"kind": "cancel", "order_id": "unknown-order"}],
            )
        with pytest.raises(ValueError, match=r"between 0\.10 and 20"):
            client.set_position_exit_orders(
                "position-1",
                0.01,
                [],
                [
                    {
                        "kind": "place",
                        "group": "sl",
                        "execution_type": "market",
                        "price": 110000,
                        "size": 0.01,
                        "trail": {"unit": "percent", "value": 25},
                    }
                ],
            )
        assert transport.request.call_count == 0
        client.close()


def test_attached_exits_support_explicit_null_removal_and_replacement():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(),
            _response({"data": {"id": "entry-1"}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-attached-exits",
            allow_order_submission=True,
        )
        client.set_attached_exits(
            "entry-1",
            take_profit_price=None,
            stop_loss_price=48000,
            replace_overlapping_exits=True,
            idempotency_key="attached-exit-1",
        )
        _, put_call = transport.request.call_args_list
        assert put_call.args[:2] == ("PUT", "/v1/orders/entry-1/attached-exits")
        assert put_call.kwargs["headers"] == {"Idempotency-Key": "attached-exit-1"}
        assert put_call.kwargs["json"] == {
            "take_profit_price": None,
            "stop_loss_price": 48000.0,
            "replace_overlapping_exits": True,
        }
        client.close()


def test_position_exit_stale_snapshot_conflict_is_not_replayed():
    response = Mock()
    response.content = b'{"error":{"code":"stale_snapshot","message":"snapshot changed"}}'
    response.json.return_value = {
        "error": {"code": "stale_snapshot", "message": "snapshot changed"}
    }
    response.status_code = 409
    response.text = "snapshot changed"
    response.headers = {}
    response.raise_for_status.side_effect = httpx.HTTPStatusError(
        "conflict", request=Mock(), response=response
    )
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [_policy_response(), response]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-stale-exits",
            allow_order_submission=True,
        )
        with pytest.raises(Exception, match="409"):
            client.set_position_exit_orders(
                "position-1",
                0.01,
                [],
                [
                    {
                        "kind": "place",
                        "group": "tp",
                        "execution_type": "market",
                        "price": 120000,
                        "size": 0.01,
                    }
                ],
            )
        assert transport.request.call_count == 2
        assert transport.request.call_args_list[-1].args[:2] == (
            "PUT",
            "/v1/positions/position-1/exit-orders",
        )
        client.close()


def test_stop_market_order_accepts_freqtrade_stop_price_and_reduce_only():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(),
            _response({"data": {"id": "stoploss-1"}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-stoploss",
            allow_order_submission=True,
        )
        client.create_order(
            market_id="binance|BTCUSDT",
            side="sell",
            size=0.001,
            expected_price=None,
            leverage=2,
            order_type="stop_market",
            order_params={"stopPrice": 48000, "reduceOnly": True},
        )
        _, post_call = transport.request.call_args_list
        assert post_call.args[:2] == ("POST", "/v1/orders")
        assert post_call.kwargs["json"]["type"] == "stop_market"
        assert post_call.kwargs["json"]["trigger_price"] == 48000
        assert post_call.kwargs["json"]["reduce_only"] is True
        assert "expected_price" not in post_call.kwargs["json"]
        client.close()


def test_modify_working_order_reconciles_order_and_policy_before_patch():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _response(
                {
                    "data": {
                        "id": "working-limit-1",
                        "status": "working",
                        "type": "limit",
                        "market_id": "binance|BTCUSDT",
                        "reduce_only": False,
                    }
                }
            ),
            _policy_response(),
            _response(
                {
                    "data": {
                        "id": "working-limit-1",
                        "status": "working",
                        "type": "limit",
                        "market_id": "binance|BTCUSDT",
                        "reduce_only": False,
                        "limit_price": "49100",
                        "initial_size": "0.002",
                        "filled_size": "0",
                        "size": "0.002",
                    }
                }
            ),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-modify",
            allow_order_submission=True,
        )
        result = client.modify_order(
            "working-limit-1",
            price=49100,
            size=0.002,
            idempotency_key="modify-1",
        )
        assert result["data"]["id"] == "working-limit-1"
        order_read, policy_read, patch_call = transport.request.call_args_list
        assert order_read.args[:2] == ("GET", "/v1/orders/working-limit-1")
        assert policy_read.args[:2] == (
            "GET",
            "/v1/accounts/account-modify/trading-policy",
        )
        assert patch_call.args[:2] == ("PATCH", "/v1/orders/working-limit-1")
        assert patch_call.kwargs["json"] == {"price": 49100.0, "size": 0.002}
        assert patch_call.kwargs["headers"] == {"Idempotency-Key": "modify-1"}
        client.close()


def test_modify_order_rejects_chase_and_terminal_order_before_patch():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-modify-reject",
            allow_order_submission=True,
        )
        transport.request.return_value = _response(
            {
                "data": {
                    "id": "chase-1",
                    "status": "working",
                    "type": "chase",
                    "market_id": "binance|BTCUSDT",
                    "reduce_only": False,
                }
            }
        )
        with pytest.raises(ValueError, match="chase orders cannot be modified"):
            client.modify_order("chase-1", price=49000)
        transport.request.return_value = _response(
            {
                "data": {
                    "id": "filled-1",
                    "status": "filled",
                    "type": "limit",
                    "market_id": "binance|BTCUSDT",
                    "reduce_only": False,
                }
            }
        )
        with pytest.raises(Exception, match="not in a modifiable working state"):
            client.modify_order("filled-1", price=49000)
        assert transport.request.call_count == 2
        client.close()


def test_gtc_limit_omits_time_in_force_from_mfp_payload():
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            _policy_response(),
            _response({"data": {"id": "gtc-limit-1"}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-gtc",
            allow_order_submission=True,
        )
        client.create_order(
            market_id="binance|BTCUSDT",
            side="buy",
            size=0.001,
            expected_price=None,
            leverage=1,
            order_type="limit",
            order_params={"limitPrice": 49000, "timeInForce": "gtc"},
        )
        payload = transport.request.call_args_list[-1].kwargs["json"]
        assert payload["type"] == "limit"
        assert payload["limit_price"] == 49000
        assert "time_in_force" not in payload
        client.close()


@pytest.mark.parametrize("order_type", ["stop_limit", "take_limit"])
def test_reduce_only_stop_limit_and_take_limit_must_use_position_exit_batch(order_type):
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-reduce-limit",
            allow_order_submission=True,
        )
        with pytest.raises(ValueError, match="set_position_exit_orders"):
            client.create_order(
                market_id="binance|BTCUSDT",
                side="sell",
                size=0.001,
                expected_price=None,
                leverage=1,
                order_type=order_type,
                order_params={
                    "triggerPrice": 48000,
                    "limitPrice": 47950,
                    "reduceOnly": True,
                },
            )
        assert transport.request.call_count == 0
        client.close()


@pytest.mark.parametrize("trail", [0.099, 20.01, 1.234, 0.125])
def test_percent_trailing_stop_rejects_out_of_range_or_overprecision(trail):
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-trail",
            allow_order_submission=True,
        )
        with pytest.raises(ValueError, match="two decimal places"):
            client.create_order(
                market_id="binance|BTCUSDT",
                side="buy",
                size=0.001,
                expected_price=49000,
                leverage=1,
                order_type="market",
                order_params={"stopLossTrail": {"unit": "percent", "value": trail}},
            )
        assert transport.request.call_count == 0
        client.close()


def test_get_request_retries_429_after_retry_after_header(monkeypatch):
    sleeps = []
    monkeypatch.setattr(
        "freqtrade.exchange.mfp_client.time.sleep",
        lambda seconds: sleeps.append(seconds),
    )
    throttled = httpx.Response(
        429,
        json={"error": {"code": "rate_limited", "message": "slow down"}},
        headers={"Retry-After": "10"},
        request=httpx.Request("GET", "https://example.invalid/v1"),
    )
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.side_effect = [
            throttled,
            _response({"data": {"status": "ok"}}),
        ]
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-get-backoff",
        )
        result = client.get_api_info()
        assert result == {"data": {"status": "ok"}}
        assert transport.request.call_count == 2
        assert sleeps == [10.0]
        client.close()


def test_mutating_request_is_never_retried_after_429(monkeypatch):
    sleeps = []
    monkeypatch.setattr(
        "freqtrade.exchange.mfp_client.time.sleep",
        lambda seconds: sleeps.append(seconds),
    )
    throttled = httpx.Response(
        429,
        json={"error": {"code": "rate_limited", "message": "slow down"}},
        headers={"Retry-After": "10"},
        request=httpx.Request("POST", "https://example.invalid/v1/orders"),
    )
    with patch("freqtrade.exchange.mfp_client.httpx.Client") as client_cls:
        transport = client_cls.return_value
        transport.request.return_value = throttled
        client = MyFundedPerpsClient(
            api_key="fp_test_example",
            account_id="account-no-write-retry",
            allow_order_submission=True,
        )
        with pytest.raises(MyFundedPerpsAPIError) as error:
            client._request("POST", "/v1/orders", payload={"market_id": "binance|BTCUSDT"})
        assert error.value.status_code == 429
        assert transport.request.call_count == 1
        assert sleeps == []
        client.close()


def test_get_quota_is_shared_across_client_instances(monkeypatch):
    import time as time_module

    clock = [100.0]
    sleeps = []

    def fake_monotonic():
        return clock[0]

    def fake_sleep(delay):
        sleeps.append(delay)
        clock[0] += delay

    monkeypatch.setattr(mfp_client_module.time, "monotonic", fake_monotonic)
    monkeypatch.setattr(mfp_client_module.time, "sleep", fake_sleep)
    key = "quota-key"
    with mfp_client_module._API_GET_REQUEST_LOCK:
        mfp_client_module._API_GET_REQUESTS[key] = __import__("collections").deque(
            [clock[0] - 1.0] * mfp_client_module._API_GET_REQUEST_LIMIT
        )

    client_one = object.__new__(MyFundedPerpsClient)
    client_one.base_url = "https://sandbox.myfundedperpetuals.com"
    client_one.api_key = "fp_test_quota"
    client_two = object.__new__(MyFundedPerpsClient)
    client_two.base_url = client_one.base_url
    client_two.api_key = client_one.api_key
    # Seed the exact per-key hash used by both instances at the limit.
    import hashlib

    state_key = hashlib.sha256(
        f"{client_one.base_url}:{client_one.api_key}".encode("utf-8")
    ).hexdigest()
    with mfp_client_module._API_GET_REQUEST_LOCK:
        mfp_client_module._API_GET_REQUESTS.clear()
        from collections import deque

        mfp_client_module._API_GET_REQUESTS[state_key] = deque(
            [clock[0] - 1.0] * mfp_client_module._API_GET_REQUEST_LIMIT
        )
    client_one._wait_for_get_quota()
    client_two._wait_for_get_quota()
    assert len(sleeps) == 2
    with mfp_client_module._API_GET_REQUEST_LOCK:
        assert len(mfp_client_module._API_GET_REQUESTS[state_key]) == (
            mfp_client_module._API_GET_REQUEST_LIMIT
        )

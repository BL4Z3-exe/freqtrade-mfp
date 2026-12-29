# GitPro: MyFundedPerps integration

## Current implementation status

The MFP-specific transport layer is being built separately from Freqtrade's
CCXT exchange abstraction. Do not configure `exchange.name=mfp` yet: the
Freqtrade order lifecycle is not wired to this client in this commit.

Implemented:
- REST authentication with environment selection from `fp_test_` / `fp_live_`.
- Market catalogue, account, account risk snapshot, execution quote, positions,
  orders, and effective trading-policy reads.
- Guarded market-order submission, order cancellation/modification, and
  position close methods. All mutations are disabled by default.
- When order submission is explicitly enabled, the client fetches a fresh
  execution quote for the exact market, side, and size, then uses the returned
  midpoint as `expected_price`; it rejects missing or invalid midpoints.
- Account WebSocket consumer with reconnect/backoff and heartbeat filtering.
- Unit tests for host selection, quote routing, the default execution lock,
  and fresh-quote enforcement before order submission.

Not yet implemented:
- Freqtrade `Exchange` subclass and resolver/config integration.
- Mapping MFP market IDs (for example `binance|BTCUSDT`) to Freqtrade pairs.
- Historical OHLCV/candle adapter and market-data WebSocket subscriptions.
- Translation between Freqtrade order/position models and MFP response models.
- End-to-end sandbox tests, partial-fill handling, reconnect recovery, and
  risk-policy enforcement inside Freqtrade's entry/exit pipeline.

## Environment

Use a sandbox key first:

```sh
export MFP_API_KEY="fp_test_..."
export MFP_ACCOUNT_ID="your-sandbox-account-id"
export MFP_API_URL="https://sandbox.myfundedperpetuals.com"
```

For live keys, use the `fp_live_` prefix and the live API host. Never place API
keys in source files, config committed to Git, logs, or issue reports.

Run the read-only connectivity check from the repository root:

```sh
python scripts/mfp_smoke_test.py
```

It reads API info, markets, accounts, the selected account snapshot, trading
policy, and open positions. It never submits or changes an order.

## Safety

- The client is read-only by default for mutations.
- Do not set `allow_order_submission=True` until the adapter passes sandbox
  integration tests.
- Freqtrade dry-run alone is not sufficient protection if a custom adapter
  bypasses Freqtrade's dry-run order path.
- The first end-to-end test must use a sandbox key and sandbox account.
- Never use the website's private/internal endpoints. Use only the documented
  public API.

## API contract references

- https://docs.myfundedperpetuals.com/quickstart
- https://docs.myfundedperpetuals.com/account-streaming
- https://docs.myfundedperpetuals.com/market-streaming
- https://docs.myfundedperpetuals.com/api-reference

# GitPro: MyFundedPerps integration

## Current implementation status

The MFP transport layer now uses the official public REST and WebSocket APIs.
The Freqtrade exchange lifecycle is not yet wired to these transports. Do not
configure `exchange.name=mfp` for live trading yet.

Implemented:
- REST authentication with environment selection from `fp_test_` / `fp_live_`.
- Market catalogue, account, account risk snapshot, execution quote, positions,
  orders, and effective trading-policy reads.
- Guarded order submission, cancellation/modification, and position close
  methods. All mutations are disabled by default.
- Fresh MFP execution quote before order submission; the returned midpoint is
  used as `expected_price`.
- Account WebSocket consumer with reconnect/backoff.
- Official MFP market-data WebSocket client:
  - `candles.history` for retained historical candles.
  - `candles` subscription for replay/live candle events.
  - Authenticated connection with compression and multiplexed requests.
  - Provider-specific market data; no silent Binance fallback.
- OHLCV normalization, validation, closed-candle filtering, timestamp ordering,
  and same-bar update deduplication in `mfp_ohlcv.py`.
- Market-data events expose decimal-string OHLCV values and millisecond
  timestamps; consumers must preserve precision and convert timestamps
  correctly.

Not yet implemented:
- Freqtrade `Exchange` subclass and resolver/config integration. This is the
  major remaining blocker: the base class assumes a CCXT exchange implementation,
  while MFP exposes a REST + WebSocket API.
- Mapping MFP market catalogue entries (provider + coin) to Freqtrade pairs.
- Freqtrade OHLCV cache/backfill and candle normalization using the new stream.
- Translation between Freqtrade order/position models and MFP response models.
- End-to-end sandbox tests, partial-fill handling, reconnect recovery, and
  risk-policy enforcement inside Freqtrade's entry/exit pipeline.
- Android/Termux dependency and runtime validation.

## MFP market-data source

MFP's official feed is:

`wss://api-stream.myfundedperpetuals.com/v1/market-data`

Use the exact `provider` and `coin` values returned by `GET /v1/markets`.
For example, Binance BTC uses coin `BTCUSDT` and provider `binance`.
Other instruments may use Bybit, Hyperliquid, Composite, Veranta, Ostium, or
another provider selected by MFP. Never mix providers for the same pair.

Historical candles use the `candles.history` request method. Live candles use
the `candles` channel with explicit intervals and provider filters. Cache
closed candles locally and backfill only missing ranges; MFP limits history
requests per API key. Keep one multiplexed socket rather than opening a new
connection for every candle request.

## Environment

Use a sandbox key first:

```sh
export MFP_API_KEY="fp_test_..."
export MFP_ACCOUNT_ID="your-sandbox-account-id"
export MFP_API_URL="https://sandbox.myfundedperpetuals.com"
```

For live keys, use the `fp_live_` prefix and the live REST host. Never place
API keys in source files, committed config, logs, or issue reports.

Run the read-only connectivity check from the repository root:

```sh
python scripts/mfp_smoke_test.py
```

It reads API info, markets, accounts, the selected account snapshot, trading
policy, and open positions. It never submits or changes an order.

## Safety

- The client is read-only by default for mutations.
- Do not enable order submission until the adapter passes sandbox integration
  tests.
- Freqtrade dry-run alone is not sufficient protection if a custom adapter
  bypasses Freqtrade's dry-run order path.
- The first end-to-end test must use a sandbox key and sandbox account.
- Never use website-private endpoints. Use only the documented public API.

## API contract references

- https://docs.myfundedperpetuals.com/quickstart
- https://docs.myfundedperpetuals.com/account-streaming
- https://docs.myfundedperpetuals.com/market-streaming
- https://docs.myfundedperpetuals.com/api-reference

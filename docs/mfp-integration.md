# GitPro: MyFundedPerps integration

## Current implementation status

The MFP transport layer is connected to an initial exported Freqtrade `Mfp`
exchange subclass. The adapter bypasses CCXT venue discovery and provides a
CCXT-shaped facade over MFP REST + candle-history APIs. This is an initial integration. Sandbox is optional; where no sandbox account
is available, use deterministic mocked lifecycle tests and explicitly approved,
small-size live validation. Keep mutations disabled by default.

Implemented:
- REST authentication with environment selection from `fp_test_` / `fp_live_`.
- Market catalogue, account, account risk snapshot, execution quote, positions,
  orders, and effective trading-policy reads.
- Guarded order submission, edit, cancellation, position close, attached-exit
  changes, and atomic position-exit batch methods. All mutations are disabled
  by default.
- Fresh sized MFP execution quote before market-order submission; the returned
  midpoint is used as `expected_price`. Limit and conditional orders use their
  explicit validated price/trigger fields instead of an unnecessary market quote.
- Authenticated account WebSocket with snapshot/resync state, sequence-gap detection, resume cursor, reconnect/backoff, and REST fallback.
- Official MFP market-data WebSocket client:
  - Bearer-authenticated connection with permessage-deflate compression.
  - One multiplexed connection for multiple provider/symbol/interval subscriptions.
  - Persistent live candle subscriptions merged with retained `candles.history` backfill.
  - A process-wide 30-requests/minute history quota coordinator and maximum four concurrent history requests per connection.
- A per-API-key REST GET coordinator capped below MFP's 60/minute limit (55/minute locally), with bounded `Retry-After` backoff for 429 GET responses only. Writes are never replayed after rate limits or ambiguous transport errors.
  - Provider-specific market data; no silent Binance fallback.
- OHLCV normalization, validation, closed-candle filtering, timestamp ordering,
  and same-bar update deduplication in `mfp_ohlcv.py`.
- Market-data events expose decimal-string OHLCV values and millisecond
  timestamps; consumers must preserve precision and convert timestamps
  correctly.

Implemented in the initial adapter:
- `Mfp` is exported from `freqtrade.exchange`, so the Freqtrade resolver can
  discover `exchange.name: mfp` without falling back to generic CCXT.
- Market identities retain MFP's exact `provider|coin` market id and map to
  Freqtrade pair symbols.
- Historical OHLCV uses the official MFP `candles.history` stream request and
  the existing validated OHLCV normalizer.
- Account balance, positions, quotes, order lookup, open-order lookup, order
  submission, cancellation, and reduce-only position close have initial mappings.
- Order submission requires both non-dry-run operation and the explicit
  `exchange.mfp_allow_order_submission: true` setting. The default is false.

Still requires additional validation before autonomous live use:
- A previous separately approved live lifecycle run (workflow
  `53003218911`, commit `97c2c961...`) exercised one 0.001 BTC market entry,
  position detection, reduce-only full close, and final flat-account check.
  That run predates the current hardening commits; the current revision's new
  order, edit, exit-batch, stream, and stoploss paths are validated with mocks
  and CI, not additional live writes. Further live mutation validation requires
  fresh, specific approval.
- Native market, limit, chase, stop-market, stop-limit, take-market, take-limit,
  take-profit, and external conditional order payloads are mapped with
  pre-submission field validation. Position-scoped market/limit/conditional
  closes use the position close endpoint; attached TP/SL and trailing-stop
  fields are mapped on supported entry orders.
- Contract-size conversion is implemented in both directions for market
  catalogue precision, order placement, normalized orders, positions, and
  position closes. Lot step, min/max size, and effective leverage are checked
  before a write.
- Account-policy preflight is cached per account and refreshed from account
  stream events or after relevant rejections. It enforces manual-trading and
  copy-follower locks, reduce-only restrictions, copy-scope restrictions,
  platform/category trading halts, and per-account cooldown. Competition
  windows/allowlists, balances, notional/exposure caps, trade-count windows,
  current margin, and fill-time conditions remain server-authoritative; a
  permissive preflight never guarantees acceptance.
- Persistent candle subscriptions, resume/reconnect, live-over-history
  same-bar merging, bounded caches, and history request rate coordination are
  implemented. CI and mocked recovery tests cover the recovery paths; prolonged
  live-stream stability and production recovery behavior remain unverified.

## REST endpoint coverage audit

The adapter's implemented REST calls were checked against the current official
v1 reference:

| Endpoint | Adapter use | Review result |
|---|---|---|
| `GET /v1` | API metadata | Implemented |
| `GET /v1/markets` | Market catalogue and account-effective leverage | Implemented |
| `GET /v1/markets/{market_id}/quote` | Fresh sized quote before market entry | Implemented; rejects `fillable=false` |
| `GET /v1/accounts` | Visible accounts | Implemented |
| `GET /v1/accounts/{account_id}` | Account and risk snapshot | Implemented |
| `GET /v1/accounts/{account_id}/trading-policy` | Effective trading policy | Implemented |
| `GET /v1/positions?account_id=...` | Open positions | Implemented; canonical schema validated |
| `GET /v1/positions/{position_id}` | Direct position lookup | Client method implemented; not part of Freqtrade polling path |
| `POST /v1/positions/{position_id}/close` | Partial/full reduce-only market, limit, or external conditional close | Market reduce-only full close live-tested once; limit, conditional, and partial-close lifecycle remain unverified |
| `GET /v1/orders` | Working orders and client-order-id recovery | Implemented; working set is bounded and complete |
| `GET /v1/orders/{order_id}` | Direct order lookup | Implemented; avoids searching a bounded recent-order page |
| `POST /v1/orders` | Entry and native limit/chase/stop/take/conditional types, attached TP/SL | Mapped with validation, policy preflight, and ambiguous-write reconciliation |
| `DELETE /v1/orders/{order_id}` | Cancel working order | Client and adapter methods implemented |
| `PATCH /v1/orders/{order_id}` | Edit working-order price and/or size | Exposed through CCXT-shaped `edit_order`; chase orders are rejected because MFP does not permit editing them |
| `PUT /v1/orders/{order_id}/attached-exits` | Add, change, or remove attached TP/SL legs | Client and adapter methods implemented with null-removal and explicit overlap acknowledgement |
| `PUT /v1/positions/{position_id}/exit-orders` | Atomic TP/SL placement, modification, cancellation, and OCO pairing | Client and adapter methods implemented with expected-position/order snapshots; stale-snapshot conflicts are surfaced without replay |

The official order schema uses `initial_size` for original quantity,
`filled_size` for executed quantity, `size` for the amount still left to fill
after partial execution, `fill_price` for execution average, and
`requested_at` for request time. The normalizer now maps those exact fields
and treats `resting`, `pending`, `partially_filled`, and
`cancel_requested` as working states. Direct order lookup is used for
server-assigned IDs because recent order history is paginated/bounded.

### Order lifecycle compatibility audit (mock-based)

The adapter and client have now been audited and hardened for the supported
market-order lifecycle:

- Explicit status mapping: working/pending/resting/partially-filled and
  cancel-requested remain open; filled maps to closed; canceled/cancelled,
  expired, and rejected/failed remain distinct terminal states.
- Quantity normalization validates finite positive original size, finite
  non-negative filled and remaining quantities, and rejects impossible
  working states. MFP's canonical `initial_size`, `filled_size`, and residual
  `size` are preserved; legacy residual-size responses are handled separately.
- A terminal `filled` response with zero `filled_size` is not inferred from
  status or price alone. It requires positive fill-price evidence plus a
  consistent MFP `position_size_after` transition; where before/after values
  are both present, their absolute size delta must equal the original order
  quantity. A non-zero remainder or contradictory evidence fails closed.
- Missing order IDs, unsupported statuses/sides, malformed collection
  responses, unknown market IDs, invalid fill prices, and inconsistent
  quantities fail closed instead of silently appearing as no order.
- A queued cancellation remains open until a later read confirms the terminal
  state. An ambiguous DELETE is never replayed: the adapter performs a direct
  GET of that order and reports the observed result, including a fill race.
- An ambiguous market-entry POST is reconciled by stable
  `client_order_id`; the POST is never repeated. Ambiguous position-close
  POSTs now use the same stable client-order-ID recovery path. Failed or
  non-unique read-only reconciliation requires manual reconciliation.
- Mutation HTTP 5xx responses are treated as ambiguous and require a status
  lookup; ordinary client errors are not retried.

### REST GET quota and retry behavior

MFP applies a shared limit of 60 GET requests per minute per API key across
REST endpoints. The client coordinates all instances in the same process with
an in-memory rolling 60-second window and caps its own traffic at 55 requests
per minute per key, leaving five requests of headroom for other tools or
processes. The limiter indexes state with a SHA-256 digest of the API host and
key; it does not use the raw API key as a dictionary key.

Only idempotent GET requests are retried after HTTP 429 responses. The client
honors a numeric `Retry-After` value, bounded to 1–30 seconds, and makes at
most two retries after the initial request. POST, PUT, PATCH, and DELETE are
never automatically replayed, including after rate limits or ambiguous
transport/server failures. Mutation outcomes must be reconciled by a
read-only order/position lookup before another write is considered.
- REST API errors inherit from CCXT's `ExchangeError` hierarchy so Freqtrade's
  exchange wrappers can apply their normal temporary/operational error handling
  instead of leaking an unrecognized transport exception.

Deterministic tests cover status transitions, partial fills, zero-filled
terminal responses, exact quantity evidence, cancellation acknowledgements
and races, malformed payloads, unknown markets, ambiguous create/close/cancel
outcomes, native order types, policy restrictions, order edits, attached exits,
OCO snapshots, account-stream recovery, candle backfill/rate limits, and
non-unit contract conversion. Live lifecycle evidence is limited to the
separately identified earlier 0.001 BTC entry/close run.

Account collateral handling uses the account's documented `risk.equity`,
`risk.available_balance`, and `risk.margin_used` values. If available balance
is omitted, it is derived only from realized wallet balance minus margin used;
the adapter does not treat equity (which may include unrealized PnL) as free
collateral. Missing collateral inputs fail closed.

A DELETE cancellation response can report that cancellation is queued. Such an
order remains normalized as working until a later direct order lookup or
account-stream update confirms a terminal canceled state.

The REST client preserves structured error codes, recovery hints, request IDs,
details, and `Retry-After`. Ambiguous order POST and position-close outcomes
are reconciled by stable `client_order_id`; an ambiguous cancellation is
reconciled with direct order GET. No write is blindly repeated. Ambiguous
order PATCHes and stale exit-batch conflicts are surfaced for fresh reads and
operator/strategy reconciliation rather than automatic replay.

Not implemented by the Freqtrade adapter: position reversal, isolated-margin
adjustments, fills-history pagination, TWAP/VWAP/scaled order workflows, bulk
close/cancel, trader lockout management, price alerts, script data, chart
setup/alerts/data/drawings, and affiliate endpoints. These are separate MFP
API capabilities, not implied by the currently supported exchange methods.

## Verified MFP position contract and position mode

The official REST reference for `GET /v1/positions` and
`GET /v1/positions/{position_id}` defines the canonical position fields:
`id`, `account_id`, `market_id`, `provider`, `symbol`, `coin`,
`side`, `size`, `entry_price`, `leverage`, `margin_mode`,
`isolated_margin_extra`, `status`, `opened_at`, and
`liquidation_price`, with close-history fields on closed positions.

The adapter now normalizes those canonical fields only:
- `side` must be exactly `long` or `short`; it is never inferred from
  positive size or order direction.
- `size` must be finite and positive. It is the MFP market quantity.
- `contract_size` comes from the matched market catalogue row. The CCXT
  position exposes `contracts = size / contract_size` and carries
  `contractSize` separately.
- `entry_price`, `leverage`, `margin_mode`, and the optional
  `liquidation_price` are validated before a position is exposed.
- The documented position response does not include mark price or
  unrealized PnL. The adapter returns `None` for those fields rather than
  inventing zero values.
- An open position for an unknown market, an invalid side, or invalid numeric
  fields raises an operational error instead of silently dropping exposure.

Contract sizing is converted at the REST boundary. Freqtrade quantities remain
in CCXT contracts; MFP requests and raw order/position responses use market
units. The adapter multiplies before submission/close and divides when
normalizing fills and positions. Lot step, minimum and maximum market size are
checked before submission. This path is covered by mocked non-unit multiplier
tests (including a 50-unit contract), but still needs provider-specific live
validation before enabling those instruments.

MFP is strictly one-way/net-position mode. Hedge mode is not supported: an
opposite-side fill reduces, closes, or flips the existing position; it cannot
create a simultaneous long and short on the same market/account. Both cross
and isolated margin are supported, as each open position reports its own
`margin_mode`.

Open positions are returned as a complete bounded set; closed positions use
cursor pagination. The adapter currently consumes only the default open
position view.

### Position reconciliation audit (mock-based)

The position adapter is hardened for Freqtrade's fetch_positions contract:

- The selected account is taken from the authenticated client. If MFP includes
  account_id in a position row, it must match the selected account; a
  cross-account row fails closed.
- market_id is authoritative. When the response also supplies provider or
  coin, those fields must agree with the resolved market identity.
- Position IDs must be present and unique. The one-way MFP model permits at
  most one open position per market; duplicate open rows fail closed rather
  than being merged or silently selected.
- Open status is explicit. Closed/liquidated/settled rows are ignored if
  returned by an endpoint variant; unknown or missing statuses fail closed.
- side must be long or short. Size, entry price, leverage, contract size,
  margin mode, and optional liquidation price are validated before exposure
  is returned to Freqtrade.
- opened_at is normalized to CCXT's millisecond timestamp whether MFP
  supplies Unix seconds, Unix milliseconds, a numeric string, or an ISO-8601
  timestamp. Invalid timestamps fail closed.
- The full position set is validated before the optional symbol filter is
  applied, so a malformed or unmanaged position on another market cannot be
  hidden by a pair-specific request.
- Mark price, unrealized PnL, notional, collateral, initial margin, and
  maintenance margin values that are not present in the documented position
  response remain None; the adapter does not fabricate them. Optional
  isolated_margin_extra is validated as finite and non-negative.

Deterministic tests cover cross-account rows, provider/coin mismatches,
timestamp variants and malformed timestamps, invalid side/size/status,
unknown markets, duplicate market rows, and contract-size conversion. The
audit does not submit or modify positions. It does not claim live mutation
validation, hedge-mode support, or complete closed-position history
reconciliation. Freqtrade's async position and working-order reads now consume
the account-stream cache only after a complete snapshot and only while
sequence/freshness checks pass. Stale, missing-account, or gapped data falls
back to REST; the same strict normalizers validate both sources.

## MFP market-data source

MFP's official feed is:

`wss://api-stream.myfundedperpetuals.com/v1/market-data`

Use the exact `provider` and `coin` values returned by `GET /v1/markets`.
For example, Binance BTC uses coin `BTCUSDT` and provider `binance`.
Other instruments may use Bybit, Hyperliquid, Composite, Veranta, Ostium, or
another provider selected by MFP. Never mix providers for the same pair.

Every market-data WebSocket upgrade requires a Bearer API key and
permessage-deflate compression. Use a read-only key where possible. The
adapter keeps one multiplexed socket and persistent `candles` subscriptions
per requested provider/coin/interval. Live events update a bounded
`openTime`-keyed cache; historical `candles.history` results backfill missing
bars without overwriting newer live updates. A shared request coordinator
enforces the documented 30-history-request/minute quota and four concurrent
history requests per connection. After disconnect/draining, topic readers
fail, the shared connection is replaced, subscriptions are re-established on
the next fetch, and history backfills the gap.

## Environment

Sandbox keys are optional. For live read-only checks, use the `fp_live_` prefix
and the live REST host. Keep the key in an environment variable or GitHub
repository secret; never place it in source files, committed config, logs, or
issue reports. Live mutations remain disabled unless explicitly opted in.

Run the read-only connectivity check from the repository root:

```sh
python scripts/mfp_smoke_test.py
```

It reads API info, markets, accounts, the selected account snapshot, trading
policy, and open positions. It never submits or changes an order.

## Freqtrade configuration (mutations disabled by default)

```json
{
  "trading_mode": "futures",
  "margin_mode": "cross",
  "exchange": {
    "name": "mfp",
    "key": "${MFP_API_KEY}",
    "account_id": "${MFP_ACCOUNT_ID}",
    "mfp_allow_order_submission": false
  }
}
```

The API key can also be supplied through `MFP_API_KEY`; never commit a real key.
The adapter maps the Freqtrade/CCXT operations listed above, not every
Freqtrade exchange feature. Exchange stoploss-on-exchange currently supports
native MFP reduce-only stop-market protection; unsupported stop-limit
stoploss configuration is rejected instead of silently converted to market.
Do not enable `mfp_allow_order_submission` until the live safety checklist is
completed and a specific controlled live test has been approved.

## Safety

- The client is read-only by default for mutations.
- Sandbox validation is optional and is not a prerequisite for read-only
  development or mocked lifecycle testing.
- Live order submission remains explicitly disabled by default.
- Freqtrade dry-run alone is not sufficient protection if a custom adapter
  bypasses Freqtrade's dry-run order path.
- Any first live mutation test requires separate, explicit approval of the
  exact market, side, size, leverage, and maximum acceptable exposure.
- Never use website-private endpoints. Use only the documented public API.

## Verified REST contract fields (official Quickstart, 2026-12-29)

The following request and catalogue fields are explicitly shown in the official
MFP Quickstart and are covered by mocked contract tests:

- `GET /v1/markets?account_id=...` returns a `data` array with account-effective
  leverage. A market row includes
  `market_id` (for example `binance|BTCUSDT`), `provider`, display
  `symbol`, stream `coin`, `tick_size`, `size_step`, `min_size`,
  `min_notional`, and `max_leverage`. The current catalogue may also include
  `effective_max_leverage`, `trading_enabled`, and `reduce_only`.
- Quote requests use
  `GET /v1/markets/{market_id}/quote?side=buy|sell&size=...`; URL-encode
  the pipe in the market id. The response includes `mid`; sized quotes also
  include `estimated_fill_price`, `slippage_bps`, `estimated_notional`,
  `estimated_fee`, and `fillable`.
- `POST /v1/orders` uses `account_id`, `market_id`, `side`, `size`,
  `expected_price`, `leverage`, `margin_mode`, optional
  `client_order_id`, and an `Idempotency-Key` header. The market-order
  Quickstart omits `type`; MFP treats an omitted type as market.
- `GET /v1/accounts` lists visible accounts; `GET /v1/accounts/{account_id}`
  returns a risk snapshot under `risk`, including `equity`,
  `available_balance`, and `margin_used`. `GET /v1/positions?account_id=...`
  lists account positions. `GET /v1/orders?account_id=...&status=working`
  returns working orders; `GET /v1/orders?client_order_id=...` recovers a
  submission by its client-generated id.
- `DELETE /v1/orders/{order_id}` cancels an order and
  `POST /v1/positions/{position_id}/close` closes/reduces a position.

The full OpenAPI 3.1 file is linked from the official API Reference. This
repository does not yet vendor that specification, and the adapter's complete
position/order response parsing is **not** certified against every response
variant. Mocked tests verify request shape and failure handling. The latest authenticated
live read-only workflow passed: account discovery and position retrieval succeeded, and
the account returned zero open positions at the time of the check. The trade-enabled
credential preflight also passed using GET-only requests, including BTCUSDT market and
trading-policy reads. Both checks reported `write_requests_sent: 0`. These checks do not
prove live order execution or reconciliation against a non-empty live position.

## API contract references

- https://docs.myfundedperpetuals.com/quickstart
- https://docs.myfundedperpetuals.com/account-streaming
- https://docs.myfundedperpetuals.com/market-streaming
- https://docs.myfundedperpetuals.com/api-reference


## Authenticated sandbox position verification

The manual `GitPro MFP validation` workflow has a read-only sandbox check.
Before running it, add these repository Actions secrets under
**Settings → Secrets and variables → Actions → New repository secret**:

- `MFP_SANDBOX_API_KEY`: an MFP sandbox API key beginning with `fp_test_`.
- `MFP_SANDBOX_ACCOUNT_ID`: the sandbox challenge account ID visible to that key.

Then open **Actions → GitPro MFP validation → Run workflow** on branch
`gitpro-mfp`. The workflow calls only `GET /v1/accounts` and
`GET /v1/positions` for the configured account. It prints the returned
position IDs, market IDs, side, size, entry price, leverage, margin mode and
status, while never printing the API key. It fails if there is no open position
to inspect, if required canonical fields are missing, if size/side is invalid,
or if duplicate same-market positions appear. No order, close, cancel, or other
write request is made.

This optional workflow is useful only if a sandbox key becomes available.
It is not required for the live-key development path described here.


## Authenticated live read-only verification

For an explicitly authorized live read-only API key, add the repository Actions
secret `MFP_LIVE_READONLY_API_KEY`. The branch workflow runs
`scripts/mfp_live_readonly_check.py` on pushes to `gitpro-mfp` and manual
dispatches. The verifier accepts only `fp_live_` keys and calls only
`GET /v1/accounts` and `GET /v1/positions`; it never submits, edits, or
cancels orders. It discovers all accounts visible to the key unless
`MFP_LIVE_ACCOUNT_ID` is configured as a repository Actions secret. Do not use a
trading-enabled key for this check; use a dedicated read-only key.


The live read-only workflow can run without opening a position. It reports the current open-position set and makes no changes. Never open a position solely to make this check pass.

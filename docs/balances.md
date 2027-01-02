# Balances

The Active Lib keeps live account and position state for the connected MoonBot
session. Application code normally does not parse balance packets directly.

For UI attached to a market chart, read position fields from `Market`, not from
a separate balance row. Balance packets mutate the live `Market` state, and
chart/order UI reads that same retained object.

## What The Library Maintains

`MarketsState` stores per-market balance/position fields directly on each live
`Market`:

- `initial_balance`, `locked_balance`;
- `pos_size`, `pos_price`, `liq_price`, `pos_dir` (`OrderType::Sell` /
  `OrderType::Buy`);
- long/short hedge position fields;
- `asset_balance`, `asset_balance_full`;
- `total_profit_b`, `total_profit_l`, `total_profit_s`;
- `max_value`, `leverage_x`, `position_type` (`PositionType::Cross` /
  `PositionType::Isolated`).

`BalancesState` exposes the core's trading balances through `global()` and
the wallet scope for [Binance Futures totals](#binance-futures-totals)
through `account_totals`.

The core also publishes per-market session profit: the value reset by the
market-table **Reset Session** action and shown as `Session` in a chart header.
It is retained on each `MarketHandle`, separately from position PnL and the
global report-profit counters.

Transferable wallet assets are a different state model. They are not chart
position fields. Use `client.balances().refresh_transfer_assets()` and
`snapshot().transfer_assets()` for the Spot/Futures/Quarterly asset lists used
by transfer UI.

Incoming balance rows are applied only for markets already known to
`MarketsState`. An unknown market name does not create an orphan balance row.

Full snapshots are authoritative for the current known market universe. If a
known market is missing from a full snapshot, the library resets the live market
balance/position fields to zero and `leverage_x = 1`. The missing row's stored
balance hash is also cleared; its per-market epoch is preserved.

Incremental updates merge only the changed rows and optionally update global
totals. Stale incremental rows are skipped per market.

The core sends a compact balance digest about every ten seconds instead of
repeating unchanged full snapshots. The library compares it with retained state
and automatically requests a full snapshot on mismatch, without making the core
query the exchange. Applications need no polling or repair logic. Recovery
depends on delivery of the digest and the full snapshot, not a fixed ten-second
deadline. Matching digests produce no application event.

For the chart's exchange-reported cumulative PnL, use
`market.balance_position().total_profit()`, including when there is no open
position. It sums the three retained profit fields. Binance supplies its
both/long/short totals; Bybit, Gate, Bitget, OKX, and HyperLiquid put their
aggregate value in `total_profit_b`. This is distinct from the resettable
session profit described below.

## Confirmation status

Read the latest snapshot on your UI tick, including when no balance event arrived.

```rust
let Some(snapshot) = client.snapshot() else { return; };
let balances = snapshot.balances();
let age = balances.last_confirmed_at.map(|at| at.elapsed());
if balances.repair_pending {
    // Show a discrepancy even if the last successful check was recent.
} else if let Some(age) = age {
    // Apply the UI's freshness threshold to this duration.
} else {
    // No confirmation yet on this connection.
}
```

- `last_confirmed_at` is a local monotonic `std::time::Instant`. A full balance
  snapshot or a fresh matching digest confirms the retained data against the
  core. This says nothing about the time of the core's last exchange query.
- `repair_pending` becomes true on a mismatch, including a wallet-only mismatch.
  The previous successful time stays available. A full snapshot or the next
  matching digest clears the flag. Incremental updates, stale digests and
  session profits never count as confirmation.
- Reconnecting clears both indicators, even when the core keeps its session.
  Retained amounts can remain visible. Wait for a new confirmation before
  showing them as current. Snapshots acquired earlier keep their original values.

Digest changes advance the published snapshot revision without emitting a
balance event. No extra refresh request is needed for the indicator.

## Reading Current State

```rust
use moonproto::{OrderType, PositionType};

let Some(state) = client.snapshot() else { return; };
let markets = state.markets();

if let Some(eth) = markets.get("ETHUSDT") {
    let pos = eth.balance_position();
    let protection = state.position_protection_for(&eth);
    let side = if pos.pos_dir == OrderType::Buy { "long" } else { "short" };
    if pos.position_type == PositionType::Isolated {
        println!("isolated liquidation line at {}", pos.liq_price);
    }
    println!(
        "pos={} entry={} liq={} lev={}x",
        pos.pos_size,
        pos.pos_price,
        pos.liq_price,
        pos.leverage_x
    );
    if protection.both.has_warning {
        println!("position is not fully covered by active close orders");
    }
    println!("direction={side}");
}

let global = state.balances().global();
println!(
    "btc_total={} locked={} full={}",
    global.btc_balance_total,
    global.btc_balance_locked,
    global.btc_balance_full
);
```

The snapshot is immutable and safe for UI code to keep. `MarketHandle` values
are stable across listing refreshes, so a chart can keep the handle for the
selected market and read fresh fields from it. Use `MarketHandle::with` for
zero-copy reads of many market fields, or `MarketHandle::balance_position` when
the UI only needs the live balance/position subset.
Use `snapshot.position_protection_for(&market)` for the chart warning that
compares the retained position with active non-emulator close orders.

## Per-Market Session Profit

```rust
let Some(state) = client.snapshot() else { return; };
let Some(market) = state.markets().find("ETH") else { return; };

// Raw value in the core's base currency.
if let Some(base) = market.session_profit() {
    println!("session profit in base currency: {base}");
}

// The chart-ready value using the retained base-currency/USD rate.
if let Some(profit) = state.session_profit_for(&market) {
    println!("Session: {:.2}$", profit.usd);
}
```

`MarketHandle::session_profit()` returns `None` until the connected core has
published this state. After the first snapshot, a real zero is `Some(0.0)`.
This distinction lets applications remain compatible with older cores without
presenting unavailable data as zero.
`snapshot.session_profit_for(&market)` additionally returns `None` until the
retained base-currency/USD conversion rate is available; the raw base-currency
value remains readable from the market handle.

The core is authoritative. A full snapshot sets omitted markets to zero;
incremental updates replace only changed values, including explicit zeros.
A newly listed market starts at known zero once a baseline has arrived.
The library detects missing updates, including the last update before an idle
period, and automatically requests a full snapshot. During repair, handles keep
their last applied values. A new connection needs a full baseline before diffs
can apply. Older cores that only send full snapshots remain supported.

Listen for both `BalanceEvent::SessionProfitsApplied` (full snapshot) and
`BalanceEvent::SessionProfitsUpdated` (changed markets), then read the retained
handles. Applications do not merge rows, count revisions, or accumulate session
profits from reports; doing so would count the same profit twice.

To reset sessions on the core:

```rust
client.settings().reset_sessions(Some("ETHUSDT"), false)?; // One market.
client.settings().reset_sessions(None, true)?; // All markets, including hourly screenshot sessions.
```

This also clears the corresponding strategy session counters. Market values
update through the core's normal broadcast, without optimistic local changes.
It is independent of `reset_profit`, which resets account profit counters.
The reset command requires a core with session-reset support.

## Getting A Fresh Snapshot

Regular UI code calls `client.balances().refresh()` and reads
`snapshot().balances()` after
`Event::Balance`:

```rust
client.balances().refresh()?;

for event in client.drain_events() {
    if matches!(event, moonproto::Event::Balance(_)) {
        if let Some(snapshot) = client.snapshot() {
            // Account totals; per-market balance/position is read from markets.
            println!("total_pnl={}", snapshot.balances().global().total_pnl);
        }
    }
}
```

The next snapshot arrives through the normal `MoonClient` event/snapshot path.
Unlike automatic digest repair, this explicit refresh also asks the core to
refresh its balances from the exchange.

## Events

```rust
use moonproto::{Event, state::BalanceEvent};

for event in client.drain_events() {
    match event {
        Event::Balance(BalanceEvent::SnapshotApplied { count, .. }) => {
            println!("full balance snapshot: rows={count}");
        }
        Event::Balance(BalanceEvent::IncrementalApplied {
            count,
            global_changed,
            ..
        }) => {
            println!("balance increment: rows={count} global={global_changed}");
        }
        Event::Balance(BalanceEvent::SessionProfitsApplied {
            nonzero_count,
            ..
        }) => {
            println!("full session profit state: non-zero markets={nonzero_count}");
        }
        Event::Balance(BalanceEvent::SessionProfitsUpdated { count, .. }) => {
            println!("session profits changed: markets={count}");
        }
        _ => {}
    }
}
```

`SnapshotApplied.count` and `IncrementalApplied.count` are counts of rows that
actually changed the read model after market filtering and stale-epoch checks.
Stale/ignored packet notifications are hidden diagnostics; the read model
remains valid and UI code does not drive recovery from them.

## Transferable Assets

MoonBot refreshes Spot, Futures, and Quarterly transferable wallet assets as
three independent wallet requests. Active Lib exposes the same user effect
without blocking the caller:

```rust
use moonproto::{Event, ExchangeKind};

client.balances().refresh_transfer_assets()?;

for event in client.drain_events() {
    if let Event::TransferAssets(ev) = event {
        println!("transfer assets event: {ev:?}");
    }
}

if let Some(snapshot) = client.snapshot() {
    for asset in snapshot.transfer_assets().get(ExchangeKind::Futures) {
        println!(
            "{} transferable={} total={}",
            asset.currency,
            asset.amount,
            asset.total
        );
    }
}
```

`balances().refresh_transfer_assets()` queues one Spot/Futures/Quarterly refresh batch and
returns immediately. Repeated full-refresh calls within five seconds are coalesced into that
requested state and do not create more Engine API calls. Each completed response updates the
library-owned state and emits a
per-wallet `Event::TransferAssets::Updated` or `UpdateFailed`. After all three
requests have answered, Active Lib emits `TransferAssetsEvent::RefreshCompleted`;
that is the UI-safe point for a complete transfer-assets refresh. Use
`balances().refresh_transfer_assets_kind(kind)` if the UI only needs one wallet.

## Diagnostic Rows

Per-market `BalanceItem` rows are a protocol parser input, not the public
terminal state. Active Lib applies them to `Market` immediately, the same way
the MoonBot core mutates live market state. For selected-market UI, keep a
`MarketHandle` and read `balance_position()`.

When applying `max_value`, a zero or near-zero incoming value does not erase a
previously known non-zero value on the live market.

## Binance Portfolio Margin

Starting with **MoonBot 7.77 A6**, a Binance USD-M core with Portfolio Margin
support reports the mode of its main account at login. Read it on the same
snapshot as the account ID. Refresh the display on `Event::IdentityUpdated`.

```rust
let pm = snapshot.auth_info().and_then(|auth| auth.binance_portfolio_margin);
```

- `Some(true)` means Portfolio Margin is active.
- `Some(false)` means Portfolio Margin is off. Multi-Assets can still be active.
- `None` means the mode is unavailable, including during reauthorization.

Use this flag for the account label. Use `account_totals` for grouping balances.
Both Portfolio Margin and Multi-Assets can report `SharedUsd`.

## Binance Futures totals

MoonBot **7.77 A2** reports which funds a Binance USD-M core represents.
Read `snapshot.balances().account_totals` after a balance event, including
global changes with zero updated markets. The SDK also checks the wallet
scope and both USD amounts during automatic balance recovery.

| `moonproto::AccountTotals` | Values for available / total | Count once per |
|---|---|---|
| `Currency` (Single-Asset) | `global().btc_balance_total` / `global().btc_balance_full` converted from the core's base currency | Binance Futures UID and base currency |
| `SharedUsd { available_usd, wallet_usd }` (Multi-Assets or Portfolio Margin) | The supplied USD pair, including a zero wallet balance | Binance Futures UID across USDT and USDC |
| `Unknown` | No confirmed scope. Keep the existing fallback and avoid inferring the mode from matching amounts. | No additional grouping information |

Use the exchange account UID (`binance_account_id`) only when known.
For one UID with two USDT cores and one USDC core, Single-Asset contributes
one USDT wallet plus one USDC wallet after conversion. Either shared mode contributes
one shared wallet. Take both values from the same current reading. Never add a
second trading balance to the shared USD total or convert it using the core's
base currency again. Keep spot and COIN-M wallets separate.

In Multi-Assets, `wallet_usd` excludes unrealized PnL. For Portfolio Margin the
core supplies `actualEquity` as `wallet_usd` and available margin as `available_usd`.
Zero is a valid balance.
Keep using the original trading fields for order sizing. For example, a trading
wallet of 6 BNFCR can coexist with an account wallet of 10 USD.

## GlobalBalance

```rust
pub struct GlobalBalance {
    pub btc_balance_total:    f64,
    pub btc_balance_locked:   f64,
    pub btc_balance_full:     f64,
    pub special_coin_balance: f64,
    pub total_pnl:            f64,
}
```

The historical `btc_` prefix does not specify the unit. For example, Binance
Futures can report trading amounts in USDT, USDC or BNFCR.
`special_coin_balance` is exchange-specific, such as BNB on Binance Futures. `total_pnl` is the
sum of per-market profit over BTC markets after the balance packet has already
updated live `Market` objects.

## API Shape

Normal UI state is:

- `snapshot().markets().get("ETHUSDT") -> MarketHandle`;
- `MarketHandle::balance_position()` for position, liquidation, leverage, PnL;
- `MarketHandle::session_profit()` or `snapshot().session_profit_for(&market)`
  for the per-market session counter;
- `snapshot().balances().global()` for trading balances;
- `snapshot().balances().account_totals` for wallet scope and shared USD amounts;
- `snapshot().transfer_assets()` for transferable wallet assets.

Raw balance packet rows stay internal to the parser/apply path and should stay
out of chart/order hot paths.

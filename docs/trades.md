# Trades

The trades stream carries exchange trades, market-maker rows, liquidation rows,
and watcher fills. `MoonClient` owns the protocol recovery logic: it detects
packet gaps, sends resend requests, applies usable resend payloads, and keeps
the live stream moving when old gaps cannot be recovered.

## Subscribe

```rust
use moonproto::TradesStreamMode;

// Choose the tape shape the UI needs.
client.streams().subscribe_all_trades(TradesStreamMode::TradesOnly)?;
// Or, for MoonBot-style heat-map rows with HyperLiquid taker wallets:
client
    .streams()
    .subscribe_all_trades(TradesStreamMode::TradesAndMarketMakers)?;
client.streams().subscribe_trades_for(
    TradesStreamMode::TradesAndMarketMakers,
    ["BTCUSDT", "ETHUSDT"],
)?;
client.streams().unsubscribe_all_trades()?;
```

`subscribe_all_trades(mode)` is the full Active Lib mode. Once the market list
is known, the library creates retained storage for all known markets and keeps
trades, liquidations, market-maker rows, LastPrice rows, 5-minute candles,
mini-candles, and derived analytics for them.

In this mode, the library automatically requests the initial full 5-minute
candle snapshot for the selected storage scope. After 15 seconds without
progress it drops the partial download. [Retry intervals](candles.md) grow
from 15 to 120 seconds on consecutive failures. Wide fragments
extend this wait even before the first complete chunk. Duplicate fragments and
unrelated traffic do not extend it. Once downloaded, local parsing and history
application finish without restarting the request. Unsubscribing cancels the pending request; changing the scope
starts a request for the new selection. After success, this startup load is
one-shot for that scope, not a periodic refresh of the core's market table.

`TradesOnly` is the exchange tape: time, price, quantity, and side. HyperLiquid
wallet/taker addresses for the MoonBot heat-map are not fields on
`TradeHistoryRow`. They arrive in market-maker sections when the stream is
subscribed with `TradesStreamMode::TradesAndMarketMakers` or when the
MM-orders subscription is enabled. Read them from the retained `mm_orders` ring
and its slot-aligned `mm_order_companion` ring.

`subscribe_trades_for(mode, markets)` sends the same server subscription, but
retains/calculates data only for the listed markets. Passing an empty market
list means all markets. This filtered storage mode is an accepted Rust API
deviation for UI clients that want lower memory usage.

For small headless capture stations, use the [Compact profile](#compact-capture-stations).

Unlike MoonBot UI, the Rust library does not subscribe to all trades unless the
application asks for it. Without a trades subscription intent, incoming trade
stream packets are treated as unexpected and are dropped instead of becoming
public events.

Before Init, the runtime defers subscribe/unsubscribe commands without sending
wire packets. After Init, subscriptions update the reconnect intent and changed
positive intent queues the server request. Every explicit
`unsubscribe_all_trades` queues the idempotent server command even when the
public read model already reports no active subscription. The disabled intent
is retained and replayed after reconnect, while positive recovery waits until a
trade packet proves that it belongs to the current server token.

## Live recording without full charts

Enable the optional Cargo feature `trade-feed` to keep your own short tape.
One subscription covers recording, optional background statistics and open charts.

```rust
use moonproto::{TradeFeedConfig, TradeRow, TradeRowKinds as K};
use std::num::NonZeroUsize;

let packets = NonZeroUsize::new(512).unwrap(); // choose for your peak traffic
let feed = client.streams().subscribe_trade_feed(
    TradeFeedConfig::new(K::TRADES | K::MM_ORDERS, packets).with_analytics()
)?;

// On the existing trade wakeup, drain this client in delivery order.
while let Some(batch) = feed.try_recv() {
    if batch.gap_before { mark_incomplete(); }
    for section in batch.sections() {
        for row in section.rows() {
            match row {
                TradeRow::Trade(t) => record(section.market(), section.kind(), t, batch.resend),
                TradeRow::MarketMaker { time, volume, q, companion } =>
                    record_heat_map(section.market(), time, volume, q, companion),
            }
        }
    }
}

// Supply the complete list of open charts. Recording continues.
client.streams().set_trade_charts(["BTCUSDT"])?;
let ticket = client.history().request_chart("BTCUSDT")?;
// Later, when the last chart closes
client.streams().set_trade_charts(std::iter::empty::<String>())?;
```

- Choose `TRADES` for the main tape, `SPOT` for the additional spot tape,
  `LIQUIDATIONS` for liquidations and `MM_ORDERS` for heat map rows.
  The latter requests MM delivery. An optional companion carries the taker
  address and its color. These rows can aggregate several fills.
- By default the feed covers every market. Use `.for_markets(["ETHUSDT"])`
  to select a subset. An empty selection here records nothing. Charts can
  be outside that subset. Filtering is local to the client.
- Omit `.with_analytics()` for recording alone. With it, the SDK maintains
  rolling volumes, price ranges, deltas and five-minute candles for background
  markets. The history sizing policy still applies, including Compact's
  omission of five-minute rings. Use normal sizing for a full screener.
- Charts start closed. Opening a chart starts detailed rings for that market.
  Show your own recording immediately. Read older data from the chart archive
  once ready. Avoid counting overlapping intervals twice. Chart downloads stay
  out of the live feed and preserve the screener's live rolling statistics.
  On close, drop old chart readers and acquire fresh readers on the next open.
- The packet limit bounds unread batches on this client. A slow reader loses
  the oldest batches. The next surviving batch has `gap_before` set. A failed
  recovery or session reset also marks a discontinuity. The signal covers the
  whole stream. Late resends keep the original row times and may arrive after
  newer trades. Continue draining ordinary client events as usual.
- The SDK restores the feed on reconnect. A different exchange or base
  currency starts a fresh market session. Recreate the feed on `MarketChanged`.
  A new trade subscription replaces the previous one. Use
  `unsubscribe_all_trades()` to stop both recording and charts.

## Events

```rust
use moonproto::Event;
use moonproto::state::{MarketHistoryReaders, SeqRingCursor, TradesEvent};

let mut cursor: Option<SeqRingCursor> = None;
let mut readers: Option<MarketHistoryReaders> = None;
let mut rows = Vec::new();
let Some(snapshot) = client.snapshot() else { return; };
let Some(market) = snapshot.markets().get("BTCUSDT") else { return; };

for event in client.drain_events() {
    if let Event::Trade(trade_event) = event {
        match trade_event {
            TradesEvent::Applied { .. } => {
                let Some(state) = client.snapshot() else { continue; };
                if readers.is_none() {
                    readers = state.market_history_readers_for(&market);
                }
                let Some(reader) = readers
                    .as_ref()
                    .and_then(|readers| readers.futures_trades.clone())
                else {
                    continue;
                };

                let cursor = cursor.get_or_insert_with(|| reader.cursor_from_now());
                rows.clear();
                let meta = reader.copy_new_since(cursor, 4096, &mut rows);
                if meta.clipped {
                    on_retained_history_gap();
                }
                on_new_trades(&rows);
            }
            _ => {}
        }
    }
}
```

`TradesEvent::Applied` is a signal, not a payload carrier. By the time it is
emitted, Active Lib has already updated live market tails and queued retained
history writes. It is not a retained-history barrier: the worker may publish the
new rows just after the event, so an immediate bounded read can legitimately
return zero rows. A UI normally resolves the selected `MarketHandle` once,
keeps the `MarketHistoryReaders` once they become available, and advances its
own `SeqRingCursor` on the event or next normal update. Re-searching by string or
rebuilding readers on every paint/event tick is unnecessary.

Gap, duplicate, out-of-order, resend, and bucket-close notifications are hidden
diagnostic telemetry. Applications do not drive recovery from them;
`MoonClient` does that automatically.

Watcher fills are emitted as `Event::WatcherFills(WatcherFillsEvent)` because
they are domain events rather than retained trade-history rows. The event carries
a shared market name; use `event.market_name.as_ref()` when matching it with UI
state.

## Load The Core Chart Archive

A live trades subscription starts filling retained history after the client
connects. When a user opens a chart, request the older history already held by
the core:

```rust
let ticket = client.history().request_chart_for(&market)?;

// Match Event::MarketHistory by ticket.id().
```

`MarketHistoryEvent::Ready` is emitted only after the archive has been merged
into the market's retained readers. The archive contains detailed futures
trades, compact mini-candles, LastPrice points, and liquidations. Configured ring
capacities still apply. Restart that chart's cursors from the oldest retained
row after `Ready` so the newly prepended history is included.

Futures trades are joined by time, not by comparing trade identities: the core
can aggregate the same trades differently in its archive and live stream.
MoonProto uses the archive up to one second before its newest trade, then the
retained live tail. If that tail is shorter or has not caught up, it uses more
of the archive instead. Existing history older than the archive is preserved.
Every group with the same timestamp comes from just one input; distinct or
identical-looking trades within that input are not deduplicated. Late live
packets cannot append trades inside the already applied archive interval.

The SDK also joins mini-candles and detailed trades at one boundary. Fully
restored trades replace their local mini-candles. If the archive starts inside
a group, the SDK keeps that group whole and omits the overlapping trades.
A mini-candle stores its first time only. The next group or first detailed
trade from the same source bounds its coverage, at most five seconds.
Use the retained mini-candles and trades after `Ready` without adding a
second copy of the archive. The original received counts and time range
remain available in the summary.

The archive is generated on demand. The one-second margin covers ordinary
aggregation/drain timing; it is not a delivery guarantee. A small volume error
at the join is possible because aggregation boundaries and timestamp precision
differ. Retained history is chart data, not an exact exchange execution ledger.
Do not infer live packet loss from different live/archive row counts. Repeating
a chart request replaces the overlap rather than accumulating both versions.

Requests for different markets may run concurrently. MoonProto assembles each
response by request identity. New Wide fragments extend its wait before a whole
chunk is assembled; duplicates and unrelated traffic do not. After 15 seconds
without download progress, it retries the complete request. Once all bytes have
arrived, local parsing and application can finish without another download. Applications
do not assemble chunks or retry protocol packets themselves. Queue the market's
trades subscription before its chart request; waiting for published readers is
not necessary. Outside the selected scope, the request fails through
`MarketHistoryEvent::Failed`. Forgetting a pair cancels its pending request.

### Hyperliquid heat map

With MoonBot **7.77 A1**, use `client.history().request_chart_with_heatmap_for(&market)`
or `request_chart_with_heatmap("BTCUSDT")` to include the core's completed
heat map groups. Pass the exact exchange symbol. Ordinary `request_chart`
and `request_server_chart` keep their existing behavior.

After `MarketHistoryEvent::Ready` for this ticket, `ticket.heatmap_rows()`
reports the number received before trimming to local capacity. `None` means
the section was unavailable. `Some(0)` means an available, empty map.
Neither removes the live entries already retained.

Use normal history sizing and `TradesAndMarketMakers` for a chart that
continues receiving live updates. Read `mm_orders` and `mm_order_companion`
at matching positions. Restart both cursors after a populated archive.
Each entry contains UTC time, signed USD volume (negative for sells),
quantity and a taker with its SDK-computed color. Entries are groups of fills.
The most recent unfinished group is excluded. The depth depends on the
core's existing history and the client's ring capacity. Compact has no MM rings.

The SDK matches overlapping groups by timestamp, taker, signed volume and
quantity. A repeated archive preserves the multiplicity of identical groups
within one snapshot. A late live copy matching an already retained group
in the covered time range is skipped. There is no unique exchange fill ID
in these rows. Archive downloads do not replay rows into the live recorder.

## Manually Download From ChartServer

For an explicit **Download history** action, use MoonBot 7.73 N6 or later:

```rust
let ticket = client.history().request_server_chart_for(&market)?;
// Scripts can use request_server_chart("BTCUSDT") with the exact exchange pair name.
```

The core downloads the archive from ChartServer and returns it without adding
it to the core's local chart. The SDK merges it into the selected market's
retained history using the same rules and `MarketHistoryEvent` as `request_chart`.
Keep `request_chart` for normal chart opening and station capture: it reads the
core's existing archive. Subscribe the market before either request.

Match completion by `ticket.id()`. On `Ready`, `summary.received.futures_trades`
is the number of trades in the received archive; `summary.received_trade_range`
contains its first and last UTC timestamps before merging or capacity trimming.
An empty tape reports zero and `None`. `summary.retained` describes the resulting
local buffers, which can include live trades or contain fewer rows.

The SDK logs the exchange, pair, received count and UTC Unix-millisecond range
under `moonproto::market_history`. Install a `log` logger to collect
these messages. Applications can format the summary timestamps for their UI.

`Failed.error` preserves the core's error code and message, including access
denial (403), a missing pair on the core or ChartServer (404), four active
downloads (503), and a ChartServer timeout with its stage and received byte
count (504). Display that message and keep the current chart. A negative reply
ends the request. A transport-idle retry continues to request ChartServer;
it does not switch to the core's local archive.

## Retained Readers

Read retained history from the latest snapshot:

```rust
let Some(snapshot) = client.snapshot() else { return; };
let Some(market) = snapshot.markets().get("BTCUSDT") else { return; };
let Some(readers) = snapshot.market_history_readers_for(&market) else { return; };

if let Some(reader) = readers.futures_trades {
    let mut last = Vec::new();
    reader.copy_last(500, &mut last);
    draw_recent_trades(&last);
}

if let Some(candles) = readers.candles_5m {
    let mut rows = Vec::new();
    candles.copy_last(300, &mut rows);
    draw_candles(&rows);
}
```

Available readers:

```rust
pub struct MarketHistoryReaders {
    pub futures_trades: Option<SeqRingReader<TradeHistoryRow>>,
    pub spot_trades: Option<SeqRingReader<TradeHistoryRow>>,
    pub liquidations: Option<SeqRingReader<TradeHistoryRow>>,
    pub mm_orders: Option<SeqRingReader<MMOrderHistoryRow>>,
    pub mm_order_companion: Option<SeqRingReader<MMOrderCompanionData>>,
    pub last_prices: Option<SeqRingReader<LastPricePoint>>,
    pub mark_prices: Option<SeqRingReader<MarkPricePoint>>,
    pub mini_candles: Option<SeqRingReader<MiniCandle>>,
    pub candles_5m: Option<SeqRingReader<Candle5mRow>>,
}
```

Each `SeqRingReader` supports:

```rust
reader.copy_last(limit, &mut out);
reader.copy_from_time(time, limit, &mut out);
reader.copy_from_time_ms(from_ms, limit, &mut out);
reader.copy_time_range(from_time, to_time, limit, &mut out);
reader.copy_time_range_ms(from_ms, to_ms, limit, &mut out);
let cursor = reader.cursor_at_or_after_time(time);
reader.copy_from_cursor(cursor, limit, &mut out);
reader.with_from_cursor(cursor, limit, |view| { /* zero-copy slices */ });
reader.copy_new_since(&mut cursor, limit, &mut out);
let drain = reader.drain_new_bounded(&mut cursor, limit, &mut out);
let (range, meta) = reader.price_range_from_cursor(cursor, limit);
let (range, meta) = reader.price_range_time_ms(from_ms, to_ms, limit);
let (volume, meta) = reader.qty_sum_time_ms(from_ms, to_ms, limit);
```

`SeqRingCursor` is the application-side "index" into a retained history. A chart
can get one from `cursor_at_or_after_time(...)` and then read from it with
`copy_from_cursor(...)` or `with_from_cursor(...)`. For "only new rows", every
consumer owns its own cursor and advances it with `copy_new_since(...)`. Do not
share one cursor between independent UI panels, strategy code, and logs. If
`copy_new_since` returns `meta.clipped = true`, that consumer was slower than the
retained ring capacity; returned rows start from the oldest still retained row.
Raw sequence-number helpers are diagnostics/test-only; normal terminal code uses
cursor and time APIs.

Time-based copy methods always return `SeqRingReadMeta`. An empty time window or
an empty retained ring is reported as `meta.copied = 0`, not as an error. If the
requested time is older than retained memory, `meta.clipped = true` and the rows
start from the oldest retained point.

For high-throughput consumers that drain in bounded batches, prefer
`drain_new_bounded`. It returns a compact public status:

```rust
pub struct SeqRingDrainMeta {
    pub copied: usize,
    pub clipped: bool,
    pub caught_up: bool,
    pub concurrent_miss: bool,
}
```

`caught_up = false` means the retained stream still had more rows than the
requested `limit`; call the drain again with the same cursor if you want to
catch up immediately. `clipped = true` means the cursor was older than the
retained capacity and the read restarted from the oldest row still available.
The dense locked backend reports `concurrent_miss = false`; the flag is reserved
for future backends that cannot keep the read range stable without retry.

For common analytics, prefer MoonProto's built-in aggregate helpers:

```rust
pub struct PriceRange {
    pub min: f32,
    pub max: f32,
    pub count: usize,
}

pub struct QtySum {
    pub sum: f64,
    pub count: usize,
}

reader.price_range_from_cursor(cursor, limit);
reader.price_range_time(from_time, to_time, limit);
reader.price_range_time_ms(from_ms, to_ms, limit);
reader.qty_sum_from_cursor(cursor, limit);
reader.qty_sum_time(from_time, to_time, limit);
reader.qty_sum_time_ms(from_ms, to_ms, limit);
```

Price ranges are available for trades, LastPrice, MarkPrice, 5m candles, and
mini-candles. Quantity/volume sums are available for trades, MM-order quantity,
5m candle volume, and mini-candle buy+sell volume. These helpers run short
tight loops inside the library and return ready aggregates, so callers do not
need a custom callback under the retained ring lock for normal min/max/sum
queries.

`scan_from_cursor` remains available for custom retained range queries that
should not build a second long-lived history. It visits rows under the ring read
lock in retained sequence order and returns caller-defined aggregate state plus
the same read metadata. The closure must be short and non-blocking: do simple
CPU work over the row, not UI rendering, logging, I/O, sleeps, or calls back
into client code. Use copy methods when the caller needs owned rows or wants to
do heavier work after releasing the ring read lock.

Retained rows preserve receive/store order. UDP resend rows can arrive late, so
timestamp order is not guaranteed. Time-range reads scan/filter retained rows
instead of assuming monotonic timestamps.

## Row Types

```rust
pub struct TradeHistoryRow {
    pub time: MoonTime,
    pub price: f32,
    pub qty: f32,
}

impl TradeHistoryRow {
    pub fn time(self) -> MoonTime;
    pub fn unix_millis(self) -> i64;
    pub fn quantity(self) -> f32;
    pub fn is_buy(self) -> bool;
    pub fn same_direction(self, other: Self) -> bool;
    pub fn traded_value(self) -> f32;
}

pub struct MMOrderHistoryRow {
    pub time: MoonTime,
    pub volume: f64,
    pub q: f64,
}

impl MMOrderHistoryRow {
    pub fn time(self) -> MoonTime;
    pub fn unix_millis(self) -> i64;
}

pub struct MMOrderCompanionData {
    /* private fields */
}

impl MMOrderCompanionData {
    pub fn taker(&self) -> &[u8; 20];
    pub fn taker_hex(&self) -> String;
    pub fn color_argb(&self) -> u32;
}

pub struct MiniCandle {
    pub time: MoonTime,
    pub cnt: i32,
    pub min_price: f32,
    pub max_price: f32,
    pub buy_vol: f32,
    pub sell_vol: f32,
}

impl MiniCandle {
    pub fn time(self) -> MoonTime;
    pub fn unix_millis(self) -> i64;
    pub fn low(self) -> f32;
    pub fn high(self) -> f32;
    pub fn buy_volume(self) -> f32;
    pub fn sell_volume(self) -> f32;
}
```

Row `time` fields are `MoonTime`. Use `time().unix_millis()` or
`time().system_time()` before displaying wall-clock time.

Futures trade direction uses the raw `qty` sign bit: sign bit clear means buy,
sign bit set means sell. Use `quantity()` for absolute quantity and `is_buy()`
for side.

Old detailed futures rows evicted from the retained futures trade ring are
compacted into `MiniCandle` rows. This keeps older chart context available
without retaining every old trade forever.

`mm_order_companion` is aligned by slot with `mm_orders` and carries the HyperDex
taker address plus the MoonBot-compatible display color. Use `taker_hex()` for
taker logs/tooltips and `color_argb()` for chart coloring.

For the heat-map / wallet map UI, drain both rings with the same cursor window:

```rust
let Some(readers) = snapshot.market_history_readers_for(&market) else { return; };
let (Some(mm_orders), Some(mm_companion)) =
    (readers.mm_orders.clone(), readers.mm_order_companion.clone())
else {
    return;
};

let mut orders = Vec::new();
let mut takers = Vec::new();
mm_orders.copy_from_cursor(cursor, limit, &mut orders);
mm_companion.copy_from_cursor(cursor, limit, &mut takers);

for (order, taker) in orders.iter().zip(takers.iter()) {
    draw_heatmap_point(order.time(), order.volume, taker.color_argb());
    show_taker_tooltip(taker.taker_hex());
}
```

## Diagnostics Fixture

When built with `feature = "diagnostics"`, `MoonClient` exposes a hidden
retained-history fixture hook for terminal stress tests:

```rust
client.diag_fill_market_history_to_capacity(
    "BTCUSDT",
    now_ms,
    moonproto::client::DIAG_MARKET_HISTORY_FILL_SPAN_MS,
)?;
```

The hook is not compiled into regular builds. It asks the retained-history
worker to fill every configured history ring for the market to its effective
capacity with chronological synthetic rows. Existing live rows remain at the
newest end; synthetic rows are inserted before them. When the library has
already seen a LastPrice, MarkPrice, trade, or candle for the market, generated
prices stay near that live price scale, so chart tests use the same Y-axis range
as the real market. After the call returns, normal `copy_*`,
`drain_new_bounded`, and aggregate reads see the fixture as ordinary retained
history, so a terminal can test full-capacity GPU upload and tail eviction
without a second fake data path.

## Candles And Derived Analytics

When trades storage is enabled, Active Lib also maintains:

- current 5-minute candle and retained 5-minute candles;
- retained LastPrice line from market updates;
- retained MarkPrice line from market updates;
- rolling 1/3/5-minute trade volumes;
- candle volumes for 5m, 15m, 30m, 1h, 2h, 3h, 24h, and 72h;
- trade, candle, LastPrice, and combined delta snapshots.

Read derived state from the snapshot:

```rust
let Some(snapshot) = client.snapshot() else { return; };
let Some(market) = snapshot.markets().get("BTCUSDT") else { return; };

if let Some(derived) = snapshot.market_history_derived_snapshot_now_for(&market) {
    draw_volume(derived.trade_volumes.five_minutes);
    draw_delta(derived.deltas.one_hour);
}

let signed = market.delta_state();
let global = snapshot.markets().global_deltas();
draw_btc_market_signals(signed.coin_1h_delta, global.btc_1h_delta, global.exchange_1h_delta);
```

For normal chart panels, read this snapshot once per UI tick for the selected
market and render volume/delta labels from it. Re-scanning retained trade or
candle rings separately for every 1m/3m/5m/1h label is unnecessary. Manual
retained-history scans are for custom analytics that intentionally differ from
the Active Lib read model.

`MarketDerivedSnapshot::deltas` is range/max-move chart analytics. MoonBot's
signed `Coin1hDelta`, `BTC1hDelta`, and `Exchange1hDelta` live in
`MarketHandle::delta_state()` and `MarketsState::global_deltas()`. Use the
signed state for BTC/exchange blink, panic, and restart guards; do not substitute
`derived.deltas.one_hour`.

```rust
pub struct RollingTradeVolumeSnapshot {
    pub one_minute: TradeVolumeTotals,
    pub three_minutes: TradeVolumeTotals,
    pub five_minutes: TradeVolumeTotals,
}

pub struct MarketDerivedSnapshot {
    pub trade_volumes: RollingTradeVolumeSnapshot,
    pub candle_volumes: CandleVolumeSnapshot,
    pub trade_deltas: DerivedDeltaSnapshot,
    pub candle_deltas: DerivedDeltaSnapshot,
    pub last_price_deltas: DerivedDeltaSnapshot,
    pub deltas: DerivedDeltaSnapshot,
    pub current_candle: Option<Candle5mRow>,
}
```

Rolling trade volumes use fixed 5-second buckets. LastPrice ranges use
5-second buckets for 1m/5m and 1-minute buckets for 15m/30m/1h. Both are
updated only by newly accepted rows, so retained chart depth does not increase
their CPU cost. Closed-candle aggregates are rebuilt only after a candles
snapshot, a 5-minute seal, or a 5-minute expiry boundary. The current candle is
then overlaid without rescanning closed history.

Derived candle calculation uses at most the newest 500 sealed 5-minute candles,
even when the public chart ring retains more. The `seventy_two_hours` fields
therefore describe the available long tail; at the full 500-candle calculation
limit that tail is about 41 hours 40 minutes.

By default, short delta labels do not use raw trade extrema. This matches the
normal core setting: `trade_volumes` are always maintained, while
`trade_deltas` stay zero and `derived.deltas` is built from candle/LastPrice
derived paths. If a terminal intentionally wants the legacy
`DeltasByTrades` behavior, opt in explicitly:

```rust
client.streams().set_deltas_by_trades(true)?;
```

Use this as a chart-analytics policy switch, not as a substitute for signed
market signal deltas. `BTC1hDelta`, `Exchange1hDelta`, and per-market signed
signal deltas remain in `snapshot.markets()`.

## Storage Configuration

```rust
use moonproto::{ClientConfig, state::MarketHistorySizing};

let cfg = ClientConfig::new(host, port, master_key, mac_key)
    .with_application(MY_APPLICATION_ID, "My trading application")
    .with_market_history(MarketHistorySizing::Auto);

// Shorter retained tails for a memory-constrained terminal.
let cfg = ClientConfig::new(host, port, master_key, mac_key)
    .with_application(MY_APPLICATION_ID, "My trading application")
    .with_market_history(MarketHistorySizing::auto_with_budget_percent(75));
```

The reader handles exist immediately, but their dense backing arrays are
allocated only when that market/category receives its first row. An unused
spot/liquidation/MM/price history therefore costs metadata, not
`capacity * row_size`. Once active, the ring remains a dense single-allocation
array for predictable chart scans and append latency.
`MarketHistorySizing::Auto` is the default: `MoonClient` waits until the market
list, connected exchange, and requested trade-storage scope are known, then
derives per-market depths from the production core's memory tiers and
exchange-specific caps. `MarketHistorySizing::auto_with_budget_percent(value)`
accepts `75..=800`, with `100` equal to the production baseline. Values below
`100` shorten the heavy trade/MM/price histories; larger values extend detailed
trade history up to its production cap without multiplying every auxiliary
ring.
`MarketHistorySizing` is non-exhaustive: application code that matches it should
include a wildcard branch so new sizing policies do not become a source-level
break.

`MoonClient` creates and owns the default history worker automatically when the
trades subscription scope becomes active. Regular applications use
`MoonClient` snapshots and readers; they do not create workers manually.
Sizing is a startup choice on `ClientConfig`; recreate the client to apply a
different policy. Use `subscribe_trades_for(...)` when the application only
needs retained chart history for selected markets.
While the worker is idle, it gradually touches the materialized retained-ring
pages using the operating system's detected page size. The walk runs on the
single writer without taking the ring data lock. Resizing publishes a new
backing address under a separate guard used only for allocation and page
walks. Packet dispatch does no page maintenance. Rings that have never received data stay unallocated and are skipped.
Removing the trades subscription removes the owned history worker and therefore
stops the warmup automatically.
After the runtime has stopped, MoonProto releases its current snapshot and
owned histories. A snapshot or history reader explicitly retained by
application code remains valid, and therefore keeps its referenced rings alive,
until that application-owned handle is dropped.

`TradesStreamMode::TradesOnly` retains trades, liquidations, prices, and
candles, but not market-maker rows. The core uses one shared trades packet, so
that packet may physically contain MM sections requested by another connected
client; MoonProto parses and skips those sections without allocating MM
history. `TradesAndMarketMakers` retains them on platforms that produce them:
Binance/FBinance, ByBit/FBybit, and Hyper/FHyper. Wallet/taker companion data is
available only on Hyper/FHyper. MM rows and companions use aligned sequence
slots so they cannot drift apart.

The retained-history worker queue is intentionally unbounded. It must not
backpressure the protocol reader or silently drop trade/order/LastPrice rows
because of a Rust-only internal cap. Under normal load the worker owns the
dense rings and applies batches quickly; if an application enables very large
retained scopes and the worker is kept overloaded for longer than the incoming
stream can be processed, memory can grow. Keep event callbacks light, use sane
history capacities/scopes, and use FireTest/diagnostics CPU summaries to catch
worker overload during integration.

## Full charts for selected markets

A terminal with a shared data provider can change local depth while connected.
Send one complete selection per provider whenever demand changes.

```rust
// Keep the union of open charts, replay jobs and other full-history users.
client.history().set_full_markets(Some(vec!["BTCUSDT".into(), "ETHUSDT".into()]))?;
// Short tails for every retained market.
client.history().set_full_markets(Some(vec![]))?;
// Back to the configured depth everywhere (the default).
client.history().set_full_markets(None)?;
```

Use exact market names. The setting survives history worker recreation and
applies to newly listed markets. It never subscribes to a market or creates
a chart for an analytics-only feed. Each background tape retains up to 2,000
futures or spot trades. Each price line, liquidation tape and mini-candle ring
retains up to 500 rows. Smaller configured limits still apply. Rolling analytics,
sealed five-minute candles, MM rows and the recording feed keep their normal scope.

The call queues a local change. Existing readers keep following the same rings.
A cursor behind the retained tail reports clipping. A selected chart keeps all
its rows. Restoring depth makes space for future rows and grows the allocation
only as needed. It does not recover discarded detail by itself.

On opening a chart, show the live tail immediately. Include the market in the
selection **before** calling `request_chart` on the same client. Keep it selected
until the last consumer has finished reading, including asynchronous exports.
There is no timeout on selection and no automatic network request. Keep the
usual first load. On reopening, a cached success needs a new request only if
`readers.archive_trimmed()` reports actual loss of archive-backed data. Check
this on demand, with at most one request in flight for the chart. A successful
full-depth application clears the indication even for an empty archive.
The core determines how far back it can supply history.

### Minute screener and five-minute recording

A busy market can trade through its tail in seconds. Use the trade reader to
obtain UTC bars across the full available interval, including evicted trades.
The same call works at normal depth. For example, reuse one output buffer
across markets in a recorder.

```rust
use moonproto::state::TradeBarInterval;
use std::collections::VecDeque;

let mut bars = VecDeque::new();
let oldest = tape.copy_utc_bars(TradeBarInterval::FiveMinutes, from, &mut bars);
```

Use `TradeBarInterval::Minute` for the screener. The result includes the bucket
containing `from` and any forming bucket. Empty buckets are omitted. On the first
pass, skip a bar starting before `oldest` and persist only closed intervals.
Volumes are unsigned. Do not add mini-candles or trades over the same time
range. The core's separate `candles_5m` reader is unchanged.

Aggregates start on the first loss of trade detail from short retention.
They keep up to 1,000 minute bars and 289 five-minute bars per affected tape
(a day of closed intervals plus the forming bar).
A full archive can replace overlapping bars. The extra storage goes away when
the detailed tape covers the saved history or resumes normal full-depth eviction.

### Freeze the current candle for a detection card

Capture the value when creating the card, before queuing background rendering.

```rust
let candle = tape.cached_current_utc_bar(TradeBarInterval::FiveMinutes, now);
```

The returned `TradeBar` is an independent copy including both volumes. The read
uses the latest saved bar in constant time, without allocating or scanning trades.
`now` checks the UTC interval. Passing an earlier timestamp later cannot undo
trades already added. No prior candle is substituted for an empty interval.

If there is no saved bar (including normal full tapes and short tapes before
the first eviction), the result is `None`. Keep the existing background read
of trades from the start of the interval up to the card's capture time.

## Compact Capture Stations

Use this profile to save a chart segment around a bot trade: the available
history before the purchase, the live tape from purchase to close, and a short
post-close tail. The station stores the segment in its own database or file;
MoonProto supplies the initial archive and subsequent live rows while retaining
only selected pairs. No core update or new protocol command is required.

**Subscribe once, request the initial archive, then keep reading the live
tape until the capture ends.** Do not replace this workflow with periodic
`request_chart` polling. Receiving the archive does not end the subscription;
the archive seeds the chart, and the live stream extends it.

```rust
use moonproto::{ClientConfig, TradesStreamMode, state::MarketHistorySizing};

let cfg = ClientConfig::new(host, port, master_key, mac_key)
    .with_application(MY_APPLICATION_ID, "My trading application")
    .with_market_history(MarketHistorySizing::compact_with_budget_percent(100));

// After connecting with cfg, select the first pair to capture.
client.streams().subscribe_trades_for(TradesStreamMode::TradesOnly, ["BTCUSDT"])?;
let ticket = client.history().request_chart("BTCUSDT")?;
// No snapshot/readers wait is needed between these two calls.
```

Each `subscribe_trades_for` call replaces the selection: pass the complete set
of pairs still needed, including earlier captures. It does not add one pair to
the previous set. Selection limits retained memory, not network traffic: while
subscribed, the core sends the exchange-wide trade stream.

`Compact` is equivalent to `compact_with_budget_percent(100)`. At 100% each
selected market has capacities of 5,000 rows per trade tape and 1,000 points per
LastPrice/MarkPrice line, liquidation tape, and mini-candle ring. Values are
clamped to **75..=200%** and scale all these capacities proportionally. Unlike
`Auto`, Compact does not depend on host RAM or exchange. The normal terminal
profile and its 75..=800% control are unchanged.

Compact defaults to a 30 ms idle network wait to reduce wakeups on capture
servers. Incoming UDP and queued application commands wake the runtime.
Use [set_network_idle_wait](client.md#idle-network-wait) to adjust the wait
independently of history sizing.

Compact has no retained MM or 5-minute candle rings and **does not automatically
request the all-market candles snapshot**, including when the selection changes.
Use `TradesOnly`; MM data is not needed for this capture workflow. Explicit
chart archive requests still work. At the usual two-second market refresh,
1,000 price points represent roughly 33 minutes, not a guaranteed time window.
Trade rings limit row count, not elapsed time.

### Station Lifecycle

1. **Purchase: start the capture.** From the application's order/report updates,
   record the trade identity, pair, and desired start time (purchase time minus
   any pre-purchase context). Add the pair to the selected set, call
   `subscribe_trades_for(TradesOnly, selected_pairs)`, then immediately request
   that pair's chart. Live data starts accumulating while the archive is in
   flight. If the station already records this pair and has the required
   history, share that recording instead of starting another subscription or
   archive request.
2. **Archive ready: seed local storage.** Match `MarketHistoryEvent::Ready` to
   the request ticket. Obtain the pair's readers from the current snapshot and
   create a `cursor_from_oldest()` for each required ring. Drain the merged
   history into the station's storage, filtering by the desired start time.
   Do not start with `cursor_from_now()`: that would skip the archive and live
   rows already received. The library performs the archive/live join; the
   station does not append a separate raw archive on top of live data.
3. **While open: keep the subscription and save new rows.** Reuse the readers,
   cursors, and batch buffers; regularly drain new rows into the same local
   recording. No repeated chart requests are needed during normal connected
   capture. Do not wait for the deal to close before reading the rings.
4. **Close: collect the tail.** Record the desired end time as the close time
   plus the configured tail. Keep recording until that interval has elapsed,
   perform a final drain, and finalize the stored segment. If the pair was
   forgotten earlier, select it again and request its archive before collecting
   the tail; that starts a fresh capture of the available closing window.
5. **Finish: release the pair.** Remove it from the selection only when no other
   capture needs it. When no pairs remain, call `unsubscribe_all_trades()`.
   This sends the wire unsubscribe and releases library-owned histories and
   the history worker.

### Save Continuously

**A retained ring is a bounded buffer, not storage for the entire deal.** At
100%, a trade tape holds 5,000 rows, not a guaranteed number of minutes. To keep
the complete captured interval without growing library RAM, continuously copy
new rows to the station's database or temporary file and finalize it at the end.
This is local ring reading, not polling the core for archives.

Use `reader.drain_new_bounded(&mut cursor, batch_size, &mut rows)` with a saved
cursor per ring. Persist each returned batch before reusing the buffer; when
`caught_up` is false, continue draining the backlog. Schedule reads frequently
enough for the selected markets' trade rate. `TradesEvent::Applied` can wake
the reader, but also read on the next normal capture update: the event is not
a retained-write barrier. `meta.clipped` means unread rows were overwritten;
mark that segment incomplete instead of silently calling it complete. See
[retained readers](#retained-readers) for the cursor API.

Keep all rows in the chosen time interval, including multiple trades with the
same timestamp. Advance by the ring cursor, not by dropping everything at or
before the last saved timestamp. Apply the desired time-window filter to each
batch; late rows need not arrive in timestamp order. Save any required price
lines, mini-candles, and liquidations through their own readers and cursors.

An archive contains only history the core still retains, trimmed to the
configured local capacities. Network loss can also leave gaps; automatic
[stream recovery](#recovery-policy) is not a lossless-recording guarantee.
Waiting for an archive or seeing `Ready` does not prove that the entire desired
time interval exists. This workflow records available chart data, not a
certified exchange execution ledger.

### Capture Limits And Cleanup

A memory-limited station can stop an unfinished capture after ten minutes:
forget the pair and discard its temporary recording, without saving a finished
segment. A later sale starts the closing-window capture described above. The
discarded middle is deliberately not recorded; do not promise a full
purchase-to-close segment for a capture cancelled by this policy.

Keep at most the station's configured number of pairs; evict older captures
when admitting a new pair at that limit. Shared pairs remain selected while
any other capture needs them. These limits are application policy, not timers
or limits automatically imposed by MoonProto.

Timers, the pair limit, eviction selection, and saving belong to the station,
not the library. **Strongly prefer a short post-sale interval, for example
5-15 seconds, and a small pair limit, for example 50.** Longer intervals keep
more captures active and increase the station's saved data. Slow local draining
can overwrite unread rows in the finite rings regardless of capture duration.
More pairs and larger rings require more VPS RAM. A small pair limit permits
a larger percentage; with more pairs, reduce the percentage or increase RAM.

To forget one pair, call `subscribe_trades_for` with the remaining nonempty
list. **An empty list means all markets, not none**; use
`unsubscribe_all_trades()` when the list becomes empty. Drop application-held
readers and snapshots that reference old rings, plus temporary row copies, when
forgetting a capture. Keeping a reader alive intentionally keeps its ring alive.
Freed allocations may be reused by the allocator instead of immediately lowering
the process's displayed working set.

`MarketHistoryEvent::Ready` confirms the chart was merged into retained history;
readers are then available in the snapshot. A request outside the current
selection, or one whose pair is forgotten before completion, produces
`MarketHistoryEvent::Failed`. Removing a pair cancels its outstanding archive
collection/retries. Re-selecting it starts fresh storage. The archive contains
what the core still retains; it cannot guarantee recovery of a discarded buy
window or every original exchange tick.

### Memory Estimate

On 64-bit builds, trade and price rows occupy 16 bytes; mini-candles occupy
32 bytes. With every Compact ring materialized at 100%, one pair uses:

```text
2 trade tapes * 5,000 * 16      = 160,000 bytes
2 price lines * 1,000 * 16      =  32,000 bytes
liquidations * 1,000 * 16       =  16,000 bytes
mini-candles * 1,000 * 32       =  32,000 bytes
total ring payload             = 240,000 bytes per pair
```

| Selected pairs | 75% | 100% | 200% |
| --- | ---: | ---: | ---: |
| 10 | 1.8 MB | 2.4 MB | 4.8 MB |
| 50 | 9 MB | 12 MB | 24 MB |
| 100 | 18 MB | 24 MB | 48 MB |

These are decimal MB of **ring payload, not total process RAM**. Rings allocate
only on first data: without a spot tape, for example, 50 futures pairs at 100%
need about 8 MB of ring payload. Add ring/analytics metadata, normal client and
protocol state, queued work, and any copies retained by the station. Chart
archives are downloaded and unpacked at the core's size before trimming to the
small rings, so concurrent archive requests cause temporary memory peaks.
Request only charts actually needed; the Compact percentage is not a total
process-memory cap.

## Recovery Policy

Subscription changes are asynchronous. MoonProto keeps the latest requested
state across reconnects and repairs reordered stream-control requests:

- After an explicit unsubscribe, incoming live trade packets trigger another
  unsubscribe, at most once per five seconds. A quiet connection is not polled.
- While subscribed, fifteen seconds without live trade packets trigger the
  existing unsubscribe/wait/subscribe sequence, even in the same connection.
  A genuinely idle core may also cause this harmless retry.
- A later explicit unsubscribe cancels the intent to resubscribe. Delayed resend
  responses do not count as evidence that the live stream is still enabled.

Applications do not need a separate subscription watchdog. Recovery is eventual,
not instantaneous: packets already in flight may arrive after unsubscribe and
are discarded without recreating retained history. Network outages or exhausted
transport retries can delay convergence until communication resumes.

MoonClient's trades recovery state maintains up to 50 gap buckets. Missing
packet numbers are requested for up to three bucket retry cycles with a delay
based on current RTT. If a bucket is still incomplete after its retry budget, it
is closed and the live stream continues. This is intentional: the protocol
should not flood the channel forever for old trade packets.

The first request uses a 32 ms reordering threshold when the core's reported
delivery ratio is at least 97%. Between 97% and 85% this rises linearly to the
normal RTT-based delay; at 85% or below the normal delay applies. Retries,
including a refunded retry, keep the normal delay. Compact still waits 30 ms.
The threshold is not a promise to send at exactly 32 ms: checks need incoming
packets and retain the 100 ms throttle.

Repeated resend payloads are suppressed before updating history, volumes,
candles or watcher fills. Gap maintenance continues even for duplicates. The
cache costs 64 KiB per client and resets on a new server session, not on a gap
reset. It remembers 8192 slots, so eviction can permit a later repeated resend;
primary packets always apply, including a primary arriving after its resend.
This is bounded duplicate suppression, not exactly-once delivery.

`MoonClient` runs the recovery tick after successfully parsed live/resend trade
packets and throttles it to roughly 100 ms. Applications should not send resend
requests manually.

## Protocol Data

Raw packet parsers, resend-state helpers, and the mutable trades recovery state
are internal protocol-test machinery. Normal applications subscribe through
`MoonClient`, react to `TradesEvent::Applied`, and read retained rows from
`MarketHistoryReaders`.

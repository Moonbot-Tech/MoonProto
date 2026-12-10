# Events And Snapshots

`MoonClient` publishes typed events and immutable snapshots. Events tell the
application what changed; snapshots let UI code read the current retained state.

The single public delivery model is `MoonEventSink`: the runtime publishes
`MoonClientEvent::Lifecycle` and `MoonClientEvent::Domain` into a sink and never
blocks on UI work. Queue draining is only one adapter for that sink, not a
separate runtime mode.

## Event Sink

Frameworks with a native event system normally use a callback sink and post into
their own main loop:

```rust
use moonproto::{ConnectConfig, MoonClient, MoonClientEvent, MoonEventSink};

let sink = MoonEventSink::callback(move |event| {
    // For callback-oriented hosts: post/emit into the framework loop.
    // Keep this callback quick; do not render or wait here.
    post_to_ui(event);
});

let client = MoonClient::connect_with_sink(cfg, ConnectConfig::new(init), sink)?;
```

`MoonEventSink::callback` has its own delivery worker: the protocol/runtime
thread only queues the event and returns. Keep the callback quick anyway, or the
delivery worker can build a backlog.

Immediate-mode UIs and CLI/tools can use the standard queue adapter. In egui,
use `queue_with_waker` and call `request_repaint()` from the waker:

```rust
let (sink, events) = moonproto::MoonEventSink::queue_with_waker({
    let ctx = egui_ctx.clone();
    move || ctx.request_repaint()
});

let client = moonproto::MoonClient::connect_with_sink(cfg, connect, sink)?;

let mut lifecycle_buf = Vec::new();
let mut event_buf = Vec::new();

events.drain_lifecycle_events_into(&mut lifecycle_buf);
for lifecycle in lifecycle_buf.drain(..) {
    handle_lifecycle(lifecycle);
}

events.drain_events_into(&mut event_buf);
for event in event_buf.drain(..) {
    handle_event(event);
}
```

`MoonClient::connect(...)` is the convenience constructor that installs this
queue adapter internally and exposes `client.drain_lifecycle_events()` /
`client.drain_events()` for simple apps and tests. Hot UI loops can use
`drain_lifecycle_events_into` / `drain_events_into` to reuse buffers.

## GUI Runtime Shape

Do not build a permanent "feed thread" that wakes every few milliseconds just
to call `drain_events()` and `snapshot()`. `MoonClient` already owns the
network/protocol runtime thread and keeps the retained state current. A polling
feed thread on top of it does not receive packets, does not protect the UI from
blocking protocol work, and usually only adds latency, wakeups, and another
state-mirroring layer.

For a production terminal, use one of these shapes:

- callback/event-loop UI: connect with `MoonEventSink::callback`, post the event
  into the framework main loop, and read snapshots from that loop when the view
  needs them;
- immediate-mode UI: connect with `MoonEventSink::queue_with_waker`, wake the UI
  on each event, and drain the queue during the normal update pass;
- CLI/demo tools: a short `drain_events() + sleep(...)` loop is acceptable when
  the program is only printing or waiting for a bounded example scenario.

Rendering code should pull from `snapshot()` / `snapshot_versioned()` on its
normal render/update cadence. Push widgets should react to events delivered by
the sink. Commands such as order actions, subscriptions, and settings updates go
through the typed `MoonClient` handles; they do not need a feed loop either.

The queue adapter is intentionally unbounded: the runtime must not drop
already-produced domain events because of a hidden capacity cap. The application
side must therefore drain it from its UI tick/event bridge. If a queue adapter
is never drained, pending events keep memory until the process hits memory
pressure. Callback sinks have the same practical rule: keep the callback quick
and post into the framework loop; blocking there only moves the backlog to the
delivery worker.

Timeout waits exist only as hidden diagnostic/script helpers.

## Domain Events

```rust
use moonproto::Event;

fn handle_event(event: Event) {
    match event {
        Event::Order(order_event) => handle_order_event(order_event),
        Event::OrderBook(book_event) => handle_orderbook_event(book_event),
        Event::Trade(trade_event) => handle_trade_signal(trade_event),
        Event::MarketHistory(history_event) => handle_chart_archive(history_event),
        Event::Markets(markets_event) => handle_markets_event(markets_event),
        Event::Balance(balance_event) => handle_balance_event(balance_event),
        Event::Account(account_event) => handle_account_event(account_event),
        Event::CandlesSnapshot(candles_event) => handle_candles_ready(candles_event),
        Event::CandleTimeframeState(state) => update_chart_timeframe(state),
        Event::Strat(strat_event) => handle_strategy_event(strat_event),
        Event::Detect(detect_event) => handle_detect_fact(detect_event),
        Event::ChartAlert(alert_event) => handle_alert_object_state(alert_event),
        Event::ChartText(rows) => redraw_chart_text(rows),
        Event::Report(report) => apply_typed_report_replication(report),
        Event::Settings(settings_event) => handle_settings_event(settings_event),
        Event::KernelHealth(health) => update_core_health(health),
        Event::News(news_event) => handle_news_event(news_event),
        Event::EngineAction(action) => handle_engine_action(action),
        Event::ServerLog(log) => append_server_log(log.time(), &log.msg),
        _ => {}
    }
}
```

`MoonClient` owns the protocol loop and runs until explicit `disconnect()`/drop.
Applications do not choose a protocol-loop duration. `MoonClient::connect`
starts the runtime and returns immediately; wait for `LifecycleEvent::Ready`
through the same non-blocking event path before treating snapshots as fully
initialized.

## Snapshots

```rust
let Some(state) = client.snapshot() else { return; };
let Some(market) = state.markets().get("BTCUSDT") else { return; };

for order in state.orders().iter() {
    redraw_order(order);
}

market.with(|market| redraw_price(market.price.bid, market.price.ask));

if let Some(book) = state.order_book_for(&market, OrderBookKind::Futures) {
    redraw_book(&book.buys, &book.sells);
}
```

`snapshot()` returns a read-only `MoonStateSnapshot`. It is not the live runtime
state and cannot mutate protocol state. UI code can keep snapshots for
rendering, while stateful commands go back through `MoonClient` handles such as
`client.orders()` and `client.trade()`.

For hot UI loops that prepare larger draw buffers, use
`snapshot_versioned()` and keep the last seen revision:

```rust
if let Some(state) = client.snapshot_versioned() {
    if Some(state.revision()) != last_revision {
        rebuild_cached_draw_data(&state);
        last_revision = Some(state.revision());
    }
}
```

The revision is local to one `MoonClient` runtime and increases whenever the
runtime publishes a fresh immutable snapshot.

## Event Shape

```rust
pub enum Event {
    KernelHealth(KernelHealth),
    News(NewsEvent),
    Order(OrderEvent),
    OrderBook(OrderBookEvent),
    Trade(TradesEvent),
    WatcherFills(WatcherFillsEvent),
    Balance(BalanceEvent),
    Account(AccountEvent),
    TransferAssets(TransferAssetsEvent),
    CoinCardCandles(CoinCardCandlesEvent),
    LiveCandle(LiveCandleEvent),
    CandleTimeframeState(CandleTimeframeStateEvent),
    CandlesSnapshot(CandlesSnapshotEvent),
    MarketHistory(MarketHistoryEvent),
    Arb(ArbEvent),
    Strat(StratEvent),
    Detect(DetectEvent),
    ChartAlert(ChartAlertEvent),
    ChartText(ChartTextSnapshot),
    ClosedSellOrderReport(ClosedSellOrderReportEvent),
    Report(ReportEvent),
    Settings(SettingsEvent),
    Markets(MarketsEvent),
    EngineAction(EngineActionEvent),
    ServerLog(ServerLogEvent),
}
```

`Event::Balance` also carries `BalanceEvent::SessionProfitsApplied` for a full
session-profit snapshot and `BalanceEvent::SessionProfitsUpdated` for changed
markets. Both fire after authoritative values are visible through retained
market handles. The library repairs missing updates automatically.
Read `market.session_profit()` for the base-currency value or
`snapshot.session_profit_for(&market)` for the chart-ready USD value.

`Event::MarketHistory` completes a demand-driven
`client.history().request_chart_for(...)` request. Match it by the returned
ticket ID. A `Ready` event is an apply barrier: the four archive sections are
already visible through the market's retained history readers. See
[`trades.md`](trades.md#load-the-core-chart-archive).

`Event::KernelHealth` reports the connected core's process CPU, whole-machine
CPU, process memory, available physical memory, logical CPU count, client/core
UDP round-trip time, and the core's order API latency to the exchange. CPU and
both latency values are reported on every protocol Ping. Memory and CPU-count
form a lower-rate profile; their `Option` fields are `None` until that profile
first arrives and then keep the last reported values in
`snapshot.kernel_health()`.

`disk_busy_percent` is available on Linux cores starting with MoonBot **7.74 F2**.
It is the share of the sampling interval the block device holding the core's data
spent on I/O, including all processes using that device. The core samples it about
every ten seconds and reports the latest sample in Ping. `Some(0)` is an idle disk.
`None` means the core has no sample or doesn't report the metric. Read it through
`snapshot.kernel_health().disk_busy_percent` or `Event::KernelHealth`.

Starting with MoonBot **7.74 F3**, `disk_used_percent` reports the space used on the Linux root filesystem (`/`),
as shown by `Use%` in `df /`. The core refreshes it about every ten seconds.
It is available through the same snapshot and event as `disk_busy_percent` and
is `None` when the core doesn't report it. `Some(0)` means 0% used.

`extreme_memory_mode` reports whether the core runs with extreme RAM savings.
It is `None` until the first Ping of a new session, then `Some(true)` or
`Some(false)`, refreshed on every Ping and included in `Event::KernelHealth`.
The mode restricts the core's market catalogue, shortens retained histories,
and disables some market-data features. Applications can use it to explain
these limits and the core's recommendation to use this mode for passive data
collection rather than terminal trading. It is independent of the SDK's
`Compact` runtime profile.
Use [`settings().set_extreme_memory_mode(enabled)`](ui.md#extreme-ram-savings-mode)
to change it on Linux systemd cores running MoonBot 7.73 N7 or later.

`core_round_trip_ms` is `None` until a Ping with a valid nonnegative RTT arrives.
`Some(0)` means a zero was received: it can be a fast round trip rounded to
milliseconds or the core's initial value before its first measurement. The wire
does not distinguish those two cases. `StartupStatus::round_trip_ms` preserves
the same distinction between missing and zero. `order_api_latency_ms` remains
`None` until the core reports a nonzero order API latency.

`core_round_trip_ms` is the full smoothed RTT. Divide it by two only when a UI
wants a one-way proximity estimate. `order_api_latency_ms` measures actual
order-related exchange request/response paths; it is not a standalone REST
ping and not a recommended polling interval.

`Event::News` covers startup history completion, live news, and live tags
catalog updates. The retained JSON is available through `snapshot.news()`; see
[`news.md`](news.md) for payload semantics and integration examples.

Core diagnostic findings arrive as `Event::Settings` with
`SettingsEvent::ProblemsUpdated` (full list) or `ProblemConfirmed { problem }`
(new fact). Read `snapshot.settings().problems`; see [problems](problems.md)
for display fields, clear/test actions, and the accepted delivery-order limitation.

Low-level diagnostic builds may also receive hidden raw/parse-failure/raw Engine
API response events. They are for FireTest/protocol dumps only; they are not a
recovery mechanism or normal application control flow.

`TradesEvent::Applied` means the packet was accepted, live market tails were
updated, and retained-history work was queued. It is not a history-worker
barrier: an immediate reader call can still observe zero new rows until the
worker publishes the batch. Read actual rows from `MarketHistoryReaders` on the
event or the next normal UI update.

`CandlesSnapshotEvent::Ready` is emitted after the initial full 5m candles
snapshot has been processed by the history worker. At that point
`market_history_readers_for(&market).candles_5m` already sees the retained rows.

`CandleTimeframeStateEvent` is the core's revision-ordered effective live
candle interval for one market. It can reflect a change made by another client.
The same state is retained in
`active_subscriptions().live_candle_timeframes`; `kind == None` means disabled.
Live candle packets for a different interval are stale and are not emitted.

`DetectEvent` is a detect/watch/chart-alert fact built by the core. It covers
ordinary strategy detect messages, watcher rows, chart-only markers, and
chart-alert fires. UI code displays/logs it and may consult the local strategy
snapshot for user-facing labels, but it does not recompute the detect.

`ChartAlertEvent` reports the accepted chart-alert object state. Read the
retained set from `snapshot().chart_alerts().for_market(...)`; the event is the
change signal, not a raw chart-object parser contract.

`ChartTextSnapshot` is a full replacement of ready chart text rows for the
currently requested chart-text market. Late snapshots for an older selected
market are dropped. Read the latest rows from `snapshot().chart_text().get(...)`
when repainting the selected chart.

`ClosedSellOrderReportEvent` is deprecated and remains only for compatibility
with existing consumers of the core's expanded Orders SQL. It does not mutate
the retained `Orders` model. New report databases should not consume it.

`ReportEvent` is the typed, resumable report-database replication domain. It
delivers the append-only schema, one transaction-sized catch-up page at a time,
typed live row upserts/deletes, open-row reconciliation, and compact offline
reconciliation of older row visibility. The application must commit each
`SyncPage` and call `MoonReports::page_applied` before the next page can be
requested. See `reports.md` for checkpoint, transaction, retry, and hard-reconnect
rules. Do not write the deprecated SQL stream and `ReportEvent` into the same
replica.

`ArbEvent` is only a change signal/summary. Incoming arb data is applied to the
selected market state, so UI code reads
`MarketHandle::arb_slot(ArbPlatformCode::...)` /
`arb_now(ArbPlatformCode::...)` from the selected market instead of handling raw
server `market_index` blocks.

`WatcherFillsEvent` contains a shared `market_name` (`event.market_name.as_ref()`),
HyperDex user address (`event.user_hex()` for display/logging), decoded fill
rows, and `MoonTime` helpers.

`ServerLogEvent` contains the server log text, severity, and typed time helpers.
Filter on `log.severity` (`LogSeverity::Info`, `Warning`, or `Error`).
MoonBot 7.73 N6 assigns the level at the event source: failures are `Error`,
recovery or degraded operation is `Warning`, and unmarked lines are `Info`.
The SDK requests levels automatically with the existing log subscription;
it does not classify messages by words in their text.
The SDK treats log lines from cores without severity support as `Info`.
Use `log.time()` / `log.unix_millis()` for UI timestamps.

```rust
if let Event::ServerLog(log) = event {
    if matches!(log.severity, moonproto::LogSeverity::Warning | moonproto::LogSeverity::Error) {
        println!("{:?}: {}", log.severity, log.msg);
    }
}
```

Server logs are enabled by default. To opt out when connecting, set
`InitConfig { subscribe_logs: false, ..InitConfig::default() }`. To change
the subscription later:

```rust
client.settings().set_logs_subscription(false)?;
client.settings().set_logs_subscription(true)?;
```

This controls log delivery from the core to this client; it does not disable
logging on the core or affect other clients. The library restores the latest
choice after reconnect. `client.active_subscriptions().server_logs` reports
the maintained intent, not a server acknowledgement. The setter returns when
queued; startup logs and already sent logs may still arrive. Older cores that
do not support this setting continue sending logs.

Disabling logs does not disable clock synchronization. Use
[`client.server_clock()`](time.md#core-clock-and-report-dates) for report-to-UTC
conversion; Ping updates it independently of log delivery.

## Domain Gate

Before Init opens the general domain gate, ordinary mutable trading packets are
dropped rather than delivered to UI code. Startup-safe strategy schema/request
and runtime state, core runtime/license/diagnostic state, and news/history payloads are
accepted earlier; a pre-init strategy snapshot request is answered only after
strategy state is ready. After Init, trades packets additionally require an
explicit trades subscription intent. This keeps unexpected stream data from
creating partial UI state without delaying safe startup metadata.

When the server token changes after reconnect, MoonProto resets per-token
trades/orderbook sync state before applying new indexed stream packets.

`SettingsEvent::SessionReset` announces invalidation of retained problems,
Telegram, watchdog, Linux-update and test-update states. Re-read their snapshot
fields to clear stale UI; a missing state means unknown, not a successful empty
server reply. Normal pushes and library recovery repopulate those fields.

`Event::IdentityUpdated` reports invalidation or confirmation of the core's
version/account pair. Read `snapshot.identity_is_current()`, `server_info()` and
`auth_info()` together. See [restart identity recovery](lifecycle.md#fresh-version-and-account-after-restart).

`SettingsEvent::TestUpdateChanged` reports a change to
`snapshot.settings().test_update`: checking status, the latest test build for
the core's platform, or a check error. The same state is available on initial
connection and after reconnect. Reading it does not start a check or an install;
see [latest test build](ui.md#latest-test-build).

## One-Shot Requests

Normal UI code queues refresh intents and consumes the resulting EventSink
events. Any unrelated packets received while the runtime is active are still
applied and remain available through the same event path. With the default queue
adapter that looks like this:

```rust
client.balances().refresh()?;

for event in client.drain_events() {
    handle_event(event);
}
```

Regular UI refreshes such as `settings().refresh()`,
`account().refresh_hedge_mode()`, and
`account().refresh_api_expiration_time()` return immediately and publish completion
through domain events plus snapshots. Account refresh results are readable from
`snapshot().account()`.

## Retained History

When all-trades storage is enabled, trade stream packets are queued to the
retained history worker. UI code reads per-market rings from snapshots:

```rust
// Keep `market`, `readers`, and per-panel cursors in UI state after the user
// selects a symbol. Do not repeat string lookup on every paint tick.
let Some(state) = client.snapshot() else { return; };
let Some(market) = selected_market.as_ref() else { return; };
if let Some(readers) = state.market_history_readers_for(market) {
    if let Some(reader) = readers.futures_trades {
        let mut rows = Vec::new();
        reader.copy_last(1000, &mut rows);
        redraw_tape(&rows);
    }
}
```

`streams().subscribe_all_trades` creates retained stores for all known markets.
`streams().subscribe_trades_for` creates them only for the requested market names.

## Runtime Ownership

`MoonClient` owns the mutable read model in the normal Active Lib path.
Applications read immutable snapshots and receive events; they do not drive
state-apply ticks or protocol pumps themselves.

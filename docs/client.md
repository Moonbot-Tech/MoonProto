# Client

`MoonClient` is the recommended application handle for one MoonProto connection.
It owns a runtime thread and keeps the active session alive until
`disconnect()` or drop.

The low-level UDP session object is an internal/diagnostic layer behind
`MoonClient`. Regular applications should not own it directly.

Create one `MoonClient` per server in regular applications.

## Configuration

Use the imported MoonBot key plus the endpoint/settings selected by the user:

```rust
let keys = moonproto::import_key(KEY_B64).expect("invalid key");
let cfg = moonproto::ClientConfig::new(
    host,
    3000,
    keys.master_key,
    keys.mac_key,
)
.with_application(MY_APPLICATION_ID, "My trading application")
.with_transport_mode(transport_mode);
let client = moonproto::MoonClient::connect(
    cfg,
    moonproto::ConnectConfig::new(moonproto::InitConfig::default()),
)?;
```

For UI/config screens, call `moonproto::parse_key_info(KEY_B64)`. It returns the
same cryptographic keys plus `display_name` equivalent to MoonBot's
`rnd + "  " + FormatDateTime("dd.mm.yyyy hh:nn", Date)` and optional suggested
endpoint/transport settings from current key exports. Those suggestions are not
mandatory: applications can pre-fill controls from them and then connect with
whatever host, port, and mode the user selected.
If the UI needs the key date separately, use `info.date()`.

```rust
let info = moonproto::parse_key_info(KEY_B64).expect("invalid key");
ui.key_label = info.display_name;
if let Some(network) = info.network {
    ui.host = network.address.map(|ip| ip.to_string()).unwrap_or_default();
    ui.port = network.port;
    ui.transport_mode = network.transport_mode;
}
```

`ClientConfig::new` sets:

- `transport_mode = TransportMode::V0`;
- random `client_id`;
- a generic `application` placeholder, which must be replaced before connecting;
- `ntp_host = Some("pool.ntp.org")` and uses one shared NTP syncer per process;
- `refresh = RefreshConfig::default()` (`UpdateMarketsList` every 2 seconds and
  `CheckBinanceTags` every 60 seconds after Init).

`TransportMode::V0` is the base transport. `TransportMode::V1` and
`TransportMode::V2` select the extended built-in transports. The selected mode
must match the server-side connection setting.

Path MTU discovery is automatic. If diagnostics mention a too-large
`SizeAck`/`ProbeMTUAck` packet, that is the expected negative result of an
internal PMTU probe, especially on Linux where the OS reports `EMSGSIZE`
(`os error 90`). User data should not be handled by applications here: large
Engine/API payloads are sliced and retried by the runtime.

Override only what you need:

```rust
use std::time::Duration;
use moonproto::{ClientConfig, RefreshConfig, TransportMode};

let cfg = ClientConfig::new(host, port, master_key, mac_key)
    .with_application(MY_APPLICATION_ID, "My trading application")
    .with_transport_mode(TransportMode::V0)
    .with_client_id(12345)
    .without_ntp()
    .with_refresh(RefreshConfig {
        update_markets_every: Some(Duration::from_secs(2)),
        check_tags_every: Some(Duration::from_secs(60)),
    });
```

Struct literals are still supported for full control.

### Application identity

Identify each product built on this SDK with its own random, nonzero
`u64` and a short description. Generate the number **once**, keep it in the
application's source, and reuse it across installations, versions and connections:

```rust
let cfg = ClientConfig::new(host, port, master_key, mac_key)
    .with_application(MY_APPLICATION_ID, "My trading application");
```

The SDK reports this label automatically when it receives the core's settings,
including at startup and after reconnection. It uses an ordinary application
message with the transport's retry budget of ten; delivery is best effort.
Until it arrives, the core has no reported product for that connection.
MoonBot 7.73 N10 records the label on the connection. This identifies the
application, not the user or machine; it is self-declared metadata, not a password
or proof of authenticity. The transport `client_id` remains independently random.
Keep the comment brief and free of personal data.

`MoonClient::connect`, `connect_with_sink` and `connect_blocking` assert in the
calling thread **before starting the runtime or sending packets**, including in
**Release**, if the ID is zero or the old generic SDK ID (`A2826717CAB9E37E`),
or the description is empty/whitespace-only. The panic message points to
`ClientConfig::with_application(...)`. This also applies to struct literals.
The constructor signature is unchanged. If your application already has its own
identity, **keep its existing ID**; no migration is needed. Do not copy the IDs
used by this repository's examples or test tools.
When passing an ID through JSON/JavaScript, preserve it as a hexadecimal string;
a JavaScript `Number` cannot represent every `u64` exactly.

NTP follows the MoonBot core's process-global model: all clients share one corrected time
offset and one background syncer. Use the same `ntp_host` for every client in a
process; if a different host is requested while the syncer is already running,
the existing worker is reused.

## Running

The recommended run path is `MoonClient::connect`:

```rust
use moonproto::{ConnectConfig, InitConfig, InitialStrategies, MoonClient, TradesStreamMode};

let client = MoonClient::connect(cfg, ConnectConfig::new(InitConfig {
    initial_strategies: Some(InitialStrategies::new(
        0,
        Vec::new(), // pass the current local strategy list if the app has one
    )),
    subscribe_trades: Some(TradesStreamMode::TradesOnly),
    // Use TradesAndMarketMakers when the UI needs heat-map MM-orders with
    // HyperLiquid taker wallet addresses.
    subscribe_orderbooks: vec!["BTCUSDT".to_string()],
    ..Default::default()
}))?;

// In a GUI this check lives in the normal UI tick / event callback.
for lifecycle in client.drain_lifecycle_events() {
    if matches!(lifecycle, moonproto::LifecycleEvent::Ready) {
        println!("MoonProto is ready");
    }
}

client.streams().subscribe_orderbook("ETHUSDT")?;
// After an order appears in events/snapshots, pass the visible &Order:
// client.orders().move_order(order, 50100.0)?;

for event in client.drain_events() {
    println!("event: {event:?}");
}
for lifecycle in client.drain_lifecycle_events() {
    println!("lifecycle: {lifecycle:?}");
}

client.disconnect()?;
client.wait_finished()?;
```

This path performs active-library work: state dispatch, per-client
`ServerTimeDelta` linking, orderbook full requests, trades gap ticks, market-index
gating, reconnect restore, and Engine API pending routing. Before the first Init,
transport reconnects do not emit background Engine API. After Init, reconnect
inside the same `MoonClient` session maintains the user-requested active-lib state.

`MoonClient::connect` starts the owned runtime thread and returns immediately.
The background runtime performs AuthDone and the one-time Init sequence, then
emits `LifecycleEvent::Ready`. Startup failure arrives as
`LifecycleEvent::ConnectFailed`. UI code does not create its own protocol thread
and does not block a paint/input callback waiting for network readiness.

For serious GUI applications, the event bridge should be tied to the UI
framework, not to a custom feed loop. Use `MoonEventSink::callback` for
callback/event-loop frameworks, or `MoonEventSink::queue_with_waker` for
immediate-mode frameworks. A `drain_events() + sleep(...)` loop is only a
CLI/demo pattern; it is not a recommended terminal architecture.

Command-line tools, scripts, and tests that do one-shot work after connect can
use `MoonClient::connect_blocking(cfg, connect, timeout)` instead: it blocks on a
single channel receive until `Ready` or failure (no busy polling). This is a
convenience for scripts, not the UI path — long-running applications use
`connect` and react to `LifecycleEvent::Ready`; UI work is gated by the async
ready state instead of blocking the caller.
Applications do not choose a finite protocol-loop duration; the session runs
until explicit `disconnect()` or drop. UI code reads typed events, lifecycle
events, and immutable snapshots:

`Ready` covers the mandatory init spine: authorization, BaseCheck/AuthCheck,
markets list/server-index map, initial price refresh, strategy schema, and the
post-init command flush. Strategy schema is
requested as soon as BaseCheck first succeeds and may be received while
AuthCheck and the market init requests are still running; `Ready` is emitted
only after the schema is applied. It does not
wait for the replies to the queued order/settings/balance/local-strategy resync,
retained 5m candles, CoinCard candles, transfer assets, or the first stream
packet; those arrive as normal domain events and snapshot updates.

```rust
if let Some(snapshot) = client.snapshot() {
    for order in snapshot.orders().iter() {
        println!("{order:?}");
    }
}
```

New order and market-level trade actions are user intents too. They are
marshalled into the runtime owner, which encodes the selected market in the
canonical v4 command:

```rust
use moonproto::{NewOrderParams, OrderSide};

let Some(snapshot) = client.snapshot() else { return; };
let Some(market) = snapshot.markets().find("BTC") else { return; };

let _ticket = client.trade().new_order(
    NewOrderParams::for_market(&market, OrderSide::Long, 50_000.0, 250.0),
)?;
client.trade().join_orders_for_market(&market, OrderSide::Long)?;
```

Existing-order actions are applied to the live `Orders` state first and only
then converted to protocol commands:

UI code should normally act on the visible `&Order` from a snapshot. Raw UID is
accepted as a selector fallback, but the runtime still resolves the live order
before sending:

```rust
if let Some(snapshot) = client.snapshot() {
    if let Some(order) = snapshot.orders().get(ui_state.selected_order_uid()) {
        client.orders().move_order(order, new_price)?;
        client.orders().cancel(order)?;
    }
}
```

Regular UI code reads maintained state and uses non-blocking Active Lib intents.
Mutations return an `EngineActionTicket` after queuing the request, and
completion arrives later as `Event::EngineAction`. Retained state updates arrive
through the matching domain snapshots/events.

```rust
client.account().refresh_hedge_mode()?;
if let Some(snapshot) = client.snapshot() {
    if let Some(market) = snapshot.markets().find("BTC") {
        let _ticket = client.account().set_leverage_for(&market, 20)?;
    }
}
client.account().set_hedge_mode(true)?;
client.account().cancel_all_orders()?;
```

User/API sends append directly to the client's unbounded priority send queues,
separate from accepted UDP packets and receive-decoded delivery. Typed domain
helpers are gated by Init:
before `domain_ready`, subscriptions update only the reconnect registry and
order/UI/strategy/balance wrappers queue no server command. After Init, the same
typed helpers append their Engine API/UI/domain commands to the send queues. The
public guarantee is no local capacity cap: dense incoming streams do not drop
queued user commands or Engine API requests.

The regular application model is `MoonClient`: one runtime owner, event sink,
snapshots, and fire-and-forget user intents. Public code should not model the
session as "run the protocol for N seconds".

## Diagnostics And FireTest

Production applications should build MoonProto without `--features diagnostics`.
The normal Active Lib surface does not expose packet-loss emulation, per-packet
CPU counters, or blackhole hooks.

The `diagnostics` feature exists for live health tests and protocol audits:
FireTest uses it to emulate packet loss, attribute sliced-response recovery, and
check that receive/apply/enqueue paths stay bounded. These counters are passive;
they never change retry, ACK, reconnect, queueing, or drop decisions.

Packet-loss emulation is an explicit exception: `set_err_emu(percent)` drops
incoming packets at the configured probability (half that rate for service
packets). Sampling is unbiased; before the 2026-10-30 correction, a configured
10% actually meant 11.71875%, and 50% meant 58.59375%.

For day-to-day development use the test guide in `tests/README.md`. Low-level
wire tracing is a separate `diagnostic-trace` feature and is intended only for
investigating concrete packet-flow bugs.

## Connection Setup

For regular applications, `MoonClient::connect` owns the setup path:

```rust
let client = MoonClient::connect(cfg, ConnectConfig::new(init))?;
```

It starts the runtime immediately and reports completion as
`LifecycleEvent::Ready`; startup errors arrive as `LifecycleEvent::ConnectFailed`.

The mandatory Ready barrier is authorization, BaseCheck, AuthCheck, the markets
list (which also builds the initial server-index map), price refresh, strategy
schema, and the post-init send flush. Before publishing `Ready`, the runtime also
queues the order snapshot, client strategy snapshot, settings, MM-orders, and
balance resync intents. Their replies are normal domain updates and may arrive
after `Ready`. `InitConfig` adds local strategies, optional stream
subscriptions, and timing.

When the core advertises startup-state recovery, Init requests a complete snapshot
of runtime, license, profit, Hyperliquid request allowance and strategy-running
state. `Ready` waits for this response; lost requests or responses are retried
without restarting completed market/schema steps. Recovery fills missing states
and preserves values already received through ordinary updates. The extra exchange
may extend connection time; it adds no polling after startup.

Older cores remain supported: without the advertised capability, Init uses the
previous sequence and sends no unsupported request. Such cores can still leave
initial states absent after `Ready` if all initial delivery attempts are lost.
An absent value is unknown, not a received zero or `false`. The Hyperliquid
allowance remains `None` for non-Hyperliquid cores. Other asynchronously requested
domain states are not covered by this startup snapshot.

The runtime keeps the client loop running while it waits for the connection and
for each Engine API response on the mandatory spine. It applies state in the
runtime owner, publishes snapshots, and fills `client.server_info()` after
`BaseCheck` and `client.auth_info()` after a successful `AuthCheck`.

Init is a one-time step for a `MoonClient` session. After it succeeds, do not
start a second init just because the UDP transport reconnected; the library
maintains the user-requested active-lib state for that session.

### Core Version and Build

Call `moonproto::core_compatibility()` to read this SDK build's minimum MoonBot
version for its complete feature set and a human-readable explanation of what
needs that version. The returned `CoreCompatibility` has two fields,
`minimum_core_version` and `comment`, and can be serialized directly into an
application's account/status response. It requires no connection or allocation.

```rust
let compatibility = moonproto::core_compatibility();
println!("Minimum core: {}", compatibility.minimum_core_version);
println!("{}", compatibility.comment);
```

The current requirement is **MoonBot 7.73 N6** for manual ChartServer downloads
and addressed core-update progress correlated by request UID. Full candle snapshots, market
chart archives and order-line snapshots use Wide transfers with progress tied
to the requested response. Initialization and core-update commands do not wait
for these downloads, so a compatible N4 core can still be updated from a client
using this SDK.

N2 adds the core-exit entry
cancellation setting, manual entry-price correction notices, and `orders().force_cancel()`
for a selected active order (ignored by older cores), plus Moon Streamer source
selection, independent reception/distribution, reconnect, diagnostics, subscriber
details and save-result replies. Older cores omit `runtime_state.moon_streamer`;
N1 retains the existing reception switch without a save receipt.
Updated N2 builds also protect strategy start/stop against reordered or repeated
requests. Original N2 builds remain compatible but use arrival order; see
[strategy controls](strats.md).
N1 also adds `trade().cancel_all_exchange_buys()` for exchange-wide entry-order
cancellation. Earlier compatible cores ignore these commands and report
`moon_stream_enabled` as `None`. See [Moon Streamer](ui.md#moon-streamer)
and [trade actions](trade_actions.md).
L8 adds reporting/privacy controls and core-wide BUY/pending cancellation. Older compatible cores ignore
reporting edits; `trade().cancel_all_buys()` still cancels entries known to the
client. L7 adds manual full strategy refresh. Update older cores before using
that feature; some older Linux builds
crash on unknown Engine requests. See [strategy refresh](strats.md#requesting-the-cores-current-list).
L6 supports prepared release updates and service settings; L5 supports
startup-state recovery but does not report prepared releases.
Earlier compatible cores can reach `Ready` without some initial runtime, license,
profit, Hyperliquid allowance or strategy-running states after packet loss.
The returned `comment` explains these limitations for account/status UI.

This metadata does not reject older cores or describe the currently connected
core. Older cores with a compatible protocol can still provide their supported
features. Platform and exchange requirements of individual features still apply.

Read `client.server_info()` (or `snapshot.server_info()`) for the core's
numeric `server_version` and optional `version_suffix`. For example, `771` and
`Some("R2")` identify version `7.71 R2`. The suffix describes the **running
binary**, not the filename requested by an update command:

- `Some("R2")`: the core reports that build suffix, without surrounding spaces.
- `Some("")`: the core reports a release build with no suffix.
- `None`: the core does not report a suffix; do not infer that it is a release.

After a detected core process restart, the library refreshes this metadata in
the background after authorization, without repeating Init. A lost or failed
request is retried at the normal 12-second request interval. Until it succeeds,
the last known metadata remains available. Read a fresh snapshot when updating
the UI; the pre-restart snapshot does not change. A reconnect to the same core
process does not trigger another metadata request.

### Fragmented Response Recovery

Full candle snapshots, market chart archives and order-line snapshots use Wide
transfers. New fragments of the requested response extend its wait before a
complete application part arrives. Duplicate fragments, Ping packets, other
requests and a reply association without data do not extend it. A late
association uses the time the data arrived, not the association's arrival time.
Completed downloads wait for local parsing and application without restarting
network delivery. `Ready` still means the data has been applied.

Wide retains the confirmed prefix when it reduces block size after an MTU change
or a silent large-packet blackhole. Its encrypted replay window is independent
of ordinary traffic. Incomplete transfers expire after a minute without useful
progress; completed/superseded receipts remain for two minutes.

The ordinary Sliced receiver keeps accepted fragments while new unique parts arrive. An
incomplete message expires after a minute without a new valid part; repeated
parts do not extend that time. Expiration never acknowledges the message as
complete. A completed message is acknowledged again without another delivery
within the existing nine-second duplicate window, while its mark remains in
the bounded completion cache.

Transport acknowledgement confirms fragment receipt, not application-level
success. The other request APIs keep their own deadlines and recovery rules.

### Init Details

Cold init does not send a separate `GetMarketsIndexes`: `GetMarketsList` builds
the server-index map from the server list order and stores the current
`PeerAppToken`. After reconnect/server-token changes, the library
refreshes `GetMarketsIndexes` before any `UpdateMarketsList` price refresh that
depends on server `mIndex` values. Init also requests the live strategy schema
as soon as BaseCheck first succeeds. The decoded schema is stored in the active
strategy state and contains strategy kinds, fields, TypeIDs, UI kind, picklists,
visibility, and chapter/layout markers. This is agreed active-library behavior:
clients use the live server schema for strategy UI metadata and typed strategy
snapshot writes
instead of a hardcoded Rust copy of core strategy fields/defaults. Only this
schema request/response is allowed through the pre-Init Strat gate; regular
strategy commands remain closed until `domain_ready`.
Periodic market refresh starts only after the mandatory strategy schema has
completed and init opens the domain gate, so startup requests do not compete
with background refresh traffic.
Critical BaseCheck/AuthCheck and core-startup-state waits use a 12-second attempt timeout.
`UpdateMarketsList`, `GetMarketsList`, and the larger strategy schema each get
45 seconds. Expiry retries only the current step and preserves completed init
gates. Transport traffic, including unrelated blocks, never extends these
initialization deadlines.
Server errors and malformed mandatory responses still fail init and leave the
domain gate closed.

Long-running applications can expose the live wait without guessing from a
fixed timeout. `MoonClient::startup_status()` reports the current gate,
cumulative startup time, useful Sliced bytes and recent receive rate, active
block counts, idle time, retries/reconnects, current/previous local UDP ports
with per-socket packet counts, RTT, PMTU, and downlink delivery quality. Read it
from the application's normal UI timer while waiting for
`LifecycleEvent::Ready`; no dedicated feed thread is required. See
[Lifecycle Events](lifecycle.md#live-startup-status).

During initial startup, `AuthCheck` follows the MoonBot core result ordering: a successful server response opens
the next init step even if the optional account payload cannot be parsed. When
the payload is valid, `client.auth_info()` contains
the parsed account metadata (`account_id`, `btc_address`, sub-account flag,
[Binance Portfolio Margin](balances.md#binance-portfolio-margin), transfer
payload limit, and Hyperliquid DEX selection). When a successful AuthCheck
payload is malformed, `auth_check_ok` remains true, `auth_info` stays `None`,
and an internal non-fatal parse note is recorded.

After a core process restart, Active Lib refreshes `BaseCheck` and `AuthCheck`
on the existing client. It publishes the new version/account pair only when both
replies are valid for that process; failed or malformed replies keep retrying.
Use `Event::IdentityUpdated` and `snapshot.identity_is_current()` to distinguish
the retained description from the confirmed new pair. See
[restart identity recovery](lifecycle.md#fresh-version-and-account-after-restart).

`ServerInfo::api_key`, returned by `client.server_info()`, is the public exchange
API key configured on the core (updated MoonBot 7.73 N9 builds). Read it without cloning through
`snapshot.server_info().api_key`. The existing server-identity refresh replaces it
after a core restart or reinitialization; no separate account refresh is needed.
`None` means the core omitted the field; `Some("")` means the configured key is empty.

`ServerInfo::spot_currencies` contains the core's available spot quote-currency
choices. Use `settings().set_spot_currency()` to select one. A change triggers
`LifecycleEvent::MarketChanged` and fresh initialization in every connected client;
see [changing the spot quote currency](ui.md#change-the-spot-quote-currency).
The `MoonClient` and saved key remain the same.

If the first BaseCheck/AuthCheck block fails, init follows the MoonBot core
startup retry path:
wait 200 ms, send one more BaseCheck, then send AuthCheck again. Both must succeed:
a lost or failed BaseCheck cannot be interpreted as an older core without
startup-state recovery. A failed second BaseCheck ends Init before AuthCheck.

`BaseCheck` retry follows the MoonBot core behavior. A normal init sends one BaseCheck
request. If a version/switch action marked `ServerUpdateSent` before init, the
init spine consumes that marker, waits up to `34 * 300ms` for
`AuthDone`, sends BaseCheck once, and if it still fails retries it 10 times with
`2000ms` pauses. The high-level UI wrappers that trigger server-update behavior
set this marker automatically:
`settings().request_release_update`, `settings().request_version_update`,
`settings().switch_dex`, and
`settings().switch_spot`.

Before init completion, ordinary mutable domain pushes are ignored. The
startup-safe exceptions are strategy schema, strategy snapshot requests/runtime
state, core runtime/license state, and news/history payloads. A pre-init strategy
snapshot request is latched and answered after schema/state initialization;
startup-safe state/news payloads are applied immediately and can precede
`Ready`. Engine API responses and transport service packets are outside this
gate because Init itself depends on Engine API. Once the mandatory Engine API
block succeeds, the helper opens the general domain gate, then sends the
post-init refresh set: order snapshot request,
full client strategy snapshot from the runtime-owned local strategy list,
settings request, MM-orders subscription state, and balance refresh request.
When the server later asks for the client's current strategy list, the runtime
replies from the same owned list; an empty list is a valid non-empty serializer
payload. Terminal code does not build or send this reply manually. The initial
MM-orders state comes from `InitConfig::subscribe_trades`: use
`TradesStreamMode::TradesAndMarketMakers` when the terminal needs heat-map rows,
or `TradesOnly` to keep those heavier sections out of the stream. If Init does
not request a trades stream, a previously queued
`set_mm_orders_subscription` intent is preserved; otherwise the post-init value
is `false`. After Init, `set_mm_orders_subscription` can change the MM state
without restarting the trades stream.

Typed outgoing domain helpers use the same Init gate. Before Init:
`subscribe_*` / `unsubscribe_*` record the latest registry intent but do not put
subscription packets into the send queue; trade wrappers, UI wrappers, strategy
wrappers, and `balance_request_refresh` queue nothing. Stateful order helpers
such as replace/cancel/stop/VStop/immune also do not mutate the local `Orders`
cache before Init. Mandatory authentication, market-list, price-refresh, and
strategy-schema requests are owned by the runtime, not by application code.
Balance bootstrap uses the normal post-init balance refresh intent. It follows
the MoonBot core behavior where the initial balance API call can report success
without carrying a serialized balance snapshot; the retained per-market balance
state is then updated by the regular balance stream.

## Trade Context

Regular UI actions do not build or pass `TradeCtx`:

```rust
let Some(snapshot) = client.snapshot() else { return; };
let Some(market) = snapshot.markets().find("BTC") else { return; };

client.trade().new_order(NewOrderParams::for_market(
    &market,
    OrderSide::Long,
    50_000.0,
    250.0,
))?;
// Existing-order actions normally use &Order from snapshot.orders().
```

Omitting `NewOrderParams::with_strategy_id(...)` creates an order without a
strategy; an explicit id attaches that strategy. Use `with_stops(...)` for
per-order initial SL, trailing and TP without changing global core settings.
These guarantees require an updated core; see
[strategy selection and initial stops](trade_actions.md#strategy-selection-and-initial-stops).

Canonical v4 order commands use market names and server order UIDs rather than
caller-built route records. The legacy `penalty` helper is the one remaining
trade action that derives `TradeCtx` from `base_currency_code` and
`exchange_code` learned during Init/BaseCheck. `new_order` also returns
`NewOrderTicket`.
`trade_route_status()` / `is_ready_to_trade()` check only that legacy route
metadata. They are not the normal readiness gate; terminal code waits for
`LifecycleEvent::Ready`.
`ticket.client_order_id` is an outbound/local label only: the server does not
echo it in the typed order stream, and the created order is identified by the
server `uid`. Normal order tables should read created orders from
`snapshot().orders()` and key them by `Order::uid`; do not attach fills, cancels,
or PnL to an optimistic row by `client_order_id`.

## Engine API Requests

User-facing UI refreshes and mutations use non-blocking Active Lib intents:

```rust
client.account().refresh_hedge_mode()?; // async; read Event::Account + snapshot().account()
client.account().refresh_api_expiration_time()?; // async; read Event::Account + snapshot().account()
client.balances().refresh_transfer_assets()?; // async; read snapshot().transfer_assets()
if let Some(snapshot) = client.snapshot() {
    if let Some(market) = snapshot.markets().get("BTCUSDT") {
        let _coin_card_ticket = client
            .candles()
            .request_coin_card_for(&market, moonproto::DeepHistoryKind::Hour4)?;
        client.account().set_leverage_for(&market, 20)?;
        client.account().confirm_risk_limit_for(&market)?;
    }
}
client.settings().refresh()?; // async; read Event::Settings + snapshot().settings()
client.account().set_hedge_mode(true)?;
```

`candles().request_coin_card_for(&market, kind)` is intentionally non-blocking:
the request marks the selected market as needing deep history, and the runtime
publishes completion after the background path fills the retained CoinCard
candles. In Rust, completion arrives as
`Event::CoinCardCandles` and the rows are readable through
`snapshot().coin_card_candles_for(&market, kind)`. The string-keyed
`request_coin_card(market, kind)` variant is a convenience for scripts/tools.
The same selected-market rule applies to account actions such as
`set_leverage_for`, `change_position_type_for`, and `confirm_risk_limit_for`;
string-keyed variants remain for scripts/tools that do not keep
`MarketHandle`s.

Chunked candles use a dedicated aggregator rather than the normal one-response
pending slot. Active Lib sends the full 5m snapshot request automatically after
trades storage is enabled, emits `Event::CandlesSnapshot` after the history
worker applies it, and chart UI reads retained rows from market history readers.
Lost chunked requests or history-worker barriers fail by event and are retried
for the same active trades scope instead of leaving the scope stuck forever.

## UI Settings Request

For the core's Telegram login and service controls, use `client.telegram()` and
`SettingsEvent::TelegramUpdated`. The [Telegram guide](telegram.md) covers phone/QR,
codes, 2FA, proxy, errors and reconnect. Its snapshots do not block `Ready`.

Confirmed core diagnostics are separate from settings refresh:
`snapshot.settings().problems` receives its initial list automatically without
blocking `Ready`. Use `client.settings().clear_problems()` and `test_problem(...)`
for explicit actions; see [core diagnostic problems](problems.md).

The UI settings channel is not an Engine API request, so it has no Engine API
pending `Receiver`. Regular UI code queues a refresh request and reacts to the
settings event:

```rust
client.settings().refresh()?;

for event in client.drain_events() {
    if matches!(
        event,
        moonproto::Event::Settings(moonproto::state::SettingsEvent::ClientSettingsUpdated)
    ) {
        if let Some(snapshot) = client.snapshot() {
            if let Some(settings) = &snapshot.settings().client_settings {
                println!(
                    "sell target = {:.4}%",
                    settings.effective_take_profit_percent()
                );
            }
        }
    }
}
```

If an application already has local UI settings before connecting, pass them in
the active-library init/settings path. This preserves MoonBot soft-read behavior
for old settings snapshots: missing tail fields keep the current local values
(`FreePositionCheck`, `VolDropLevel`, `UseStopMarket`, AutoStart settings, hotkey
prices, `JoinSellKind`, and `SignOrders` for old versions) instead of being
reset to Rust defaults.

## Order Snapshot Request

Regular UI code queues an order snapshot refresh and then reads the active order
model after order events:

```rust
use moonproto::state::OrderEvent;

client.orders().request_snapshot()?;

for event in client.drain_events() {
    if matches!(event, moonproto::Event::Order(OrderEvent::Snapshot | OrderEvent::ParkedChanged)) {
        if let Some(snapshot) = client.snapshot() {
            let orders = snapshot.orders();
            println!("attached={} waiting for markets={}", orders.len(), orders.parked().len());
        }
    }
}
```

`Snapshot` reports one applied page. See [orders waiting for a market](orders.md#orders-waiting-for-a-market)
for how to display the separate waiting list.

## Balance Snapshot Request

For a freshness indicator, read the [confirmation status](balances.md#confirmation-status)
from the latest snapshot. A successful periodic check can be silent.

To request an explicit refresh, queue it and read the model after balance events.

```rust
client.balances().refresh()?;

for event in client.drain_events() {
    if matches!(event, moonproto::Event::Balance(_)) {
        if let Some(snapshot) = client.snapshot() {
            println!("markets={}", snapshot.markets().market_count());
            println!("available for trading={}", snapshot.balances().global().btc_balance_total);
            println!("account totals={:?}", snapshot.balances().account_totals);
        }
    }
}
```

## Subscriptions

Use registry-aware methods:

```rust
use moonproto::TradesStreamMode;

client.streams().subscribe_all_trades(TradesStreamMode::TradesOnly)?;
client.streams().subscribe_trades_for(
    TradesStreamMode::TradesOnly,
    ["BTCUSDT", "ETHUSDT"],
)?;
client.streams().subscribe_orderbook("BTCUSDT")?;
client.streams().subscribe_orderbooks(["ETHUSDT", "SOLUSDT"])?;
client.streams().subscribe_candles(["BTCUSDT"], moonproto::DeepHistoryKind::Hour4)?;
client.streams().set_deltas_by_trades(false)?;
client.streams().unsubscribe_orderbook("BTCUSDT")?;
client.streams().unsubscribe_orderbooks(["ETHUSDT", "SOLUSDT"])?;
client.streams().unsubscribe_candles(["BTCUSDT"])?;
client.streams().unsubscribe_all_orderbooks()?;
client.streams().unsubscribe_all_trades()?;
```

The runtime records the latest subscription intent, defers it until Init when
needed, and restores it after reconnect. Application code subscribes once.

- All-trades is opt-in. `unsubscribe_all_trades()` always sends the idempotent
  remote stop after Init and keeps that disabled intent across reconnects.
- Orderbooks are tracked by market name; use the high-level single, batch, or
  all-clear helpers so the reconnect registry stays correct.
- Live candles keep one effective timeframe per market. A later subscribe for
  selected markets changes only those markets; read the current map from
  `active_subscriptions().live_candle_timeframes`.
- The runtime waits for fresh server market mappings before restoring indexed
  streams after a hard server-session change.

Regular applications call the `MoonClient` handle from their UI/runtime layer:

```rust
client.streams().subscribe_orderbooks(["ETHUSDT", "SOLUSDT"])?;
client.settings().set_mm_orders_subscription(true)?;
client.balances().refresh()?;
client.strategies().sell_price_update(strategy_id, sell_price)?;
```

Typed command methods append into the same unbounded priority send queues after
Init. Before Init, the runtime defers subscription commands and other domain
commands queue nothing. Neither path has a local capacity cap.

Order actions with local stateful effects, such as replace/cancel/panic,
stop/VStop, and immune clicks, are intents on `client.orders()`. The runtime
owner applies them to live `Orders` before queueing protocol commands.

## Idle Network Wait

Adjust a connected client when it moves between the background and an open chart:

```rust
use std::time::Duration;

client.set_network_idle_wait(Some(Duration::from_millis(80))); // background
client.set_network_idle_wait(Some(Duration::from_millis(5)));  // foreground
client.set_network_idle_wait(None); // restore this client's profile default
```

The default is 5 ms, or 30 ms for Compact. The override uses whole milliseconds
clamped to 5 through 100. It survives reconnects and does not change retained
history, subscriptions or the core. A new value interrupts the current wait.

Incoming UDP and queued application commands (including order actions) wake
the network thread immediately on all profiles. This removes the idle wait
from the command path. The runtime still processes queued work in order.
With an override, startup, reconnect, pending reliable sends and bulk transfers
use the short 5 ms wait. On quiet connections, periodic checks can run up to
one chosen interval later. Busy feeds already wake on incoming traffic.

## Periodic Refresh

`ClientConfig.refresh` controls automatic background Engine API requests.
The default matches the MoonBot active-client cadence, but refresh ticks are
gated by Init: transport `Fine` alone never starts `UpdateMarketsList` or
`CheckBinanceTags`.

```rust
RefreshConfig {
    update_markets_every: Some(Duration::from_secs(2)),
    check_tags_every: Some(Duration::from_secs(60)),
}
```

Set either field to `None` if the application wants to own that refresh manually.
Tag refresh runs once after Init and then at the configured interval.
An hour boundary does not trigger extra requests or reset the schedule.

## Observability

```rust
let lifecycle_events = client.drain_lifecycle_events();
let domain_events = client.drain_events();
let revision = client.snapshot_revision();
let snapshot = client.snapshot();
let subscriptions = client.active_subscriptions();
let server_info = client.server_info();
let auth_info = client.auth_info();
```

Regular applications observe connection and domain state through `MoonClient`
events, lifecycle events, immutable snapshots, active subscription state, and
request-result events. Low-level packet counters/PMTU/sliced internals belong
to diagnostics and FireTest, not to the terminal runtime model. For multiple
independent server connections, create one `MoonClient` per server.

## Shutdown

```rust
client.disconnect()?;
client.wait_finished()?;
```

`disconnect` schedules final shutdown and returns immediately. `wait_finished`
is the explicit shutdown barrier; use it during application exit or scripts when
you need to wait until the runtime thread has actually exited. Disconnect also
sets the internal shutdown flag that interrupts startup/protocol waits, so
`wait_finished` is not supposed to sit through the full connect/init timeout.
Dropping `MoonClient` performs the same shutdown best-effort. To reconnect after
final shutdown, create a new `MoonClient`.

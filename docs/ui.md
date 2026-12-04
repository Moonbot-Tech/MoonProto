# UI Channel

The UI channel carries bot settings and UI-originated control commands:
settings snapshots, strategy start/stop, market-maker subscription, version
update control, leverage management, trigger management, DEX/spot switching, and
arb activation notifications. It also carries retained runtime, license, and
profit-counter state and [confirmed core diagnostics](problems.md).
The core's Telegram account and service have a separate typed handle,
`client.telegram()`; see [Telegram login and controls](telegram.md).

Applications normally receive UI updates through `Event::Settings` and send
user intents through `MoonClient` settings/update/switch helpers.

## Change the Spot Quote Currency

MoonBot 7.73 N11 reports the available choices in `server_info().spot_currencies`.
Use those choices directly; an empty list means this account or exchange cannot
switch. Submit one user action:

```rust
use moonproto::BaseCurrency;
let ticket = client.settings().set_spot_currency(BaseCurrency::USDC)?;
```

A no-op or refusal produces `Event::EngineAction`; match it with
`ticket.matches(&event)` and show the core's `error_msg` on refusal. An accepted
change closes all connected sessions. The same `MoonClient` automatically
reauthorizes with the saved key, emits `LifecycleEvent::MarketChanged`, replaces
its old market state and emits `Ready`. Confirm the selected currency from the
fresh snapshot. A missing reply alone does not mean rejection; do not automatically
resubmit the action.

All clients recover, including a station whose operator did not press the button.
The core identity and connection target stay the same. The library discards old
market-specific subscriptions and commands queued before the new market is ready.
It preserves the log preference and an all-market trades subscription; a subscription
to selected old market names must be selected again in the new market.

On `MarketChanged`, clear the terminal's old chart selection. After `Ready`, select
markets from the fresh snapshot and subscribe to their streams normally. Build
chart order parameters with `NewOrderParams::for_market()` or
`PendingOrderParams::for_market()`; a retained handle from the previous market
cannot place an order even if its name appears again. String constructors reject
absent markets and reference-only pairs outside the core's selected quote currency.

The core refuses a currency change while it manages active orders. This is a
market switch, not another account entry or a copy of the core.

For control meanings, units and dependencies, use the
[MoonDoc settings reference](https://github.com/Moonbot-Tech/MoonDoc/blob/main/reference/settings/README.md).
Its [API selection guide](https://github.com/Moonbot-Tech/MoonDoc/blob/main/reference/settings/10-settings-apis.md)
distinguishes saved configuration, compact controls and one-time actions.

## Receiving Settings

```rust
use moonproto::Event;
use moonproto::state::SettingsEvent;

for event in client.drain_events() {
    if let Event::Settings(settings_event) = event {
        match settings_event {
            SettingsEvent::ClientSettingsUpdated => {
                let Some(state) = client.snapshot() else { continue; };
                if let Some(settings) = &state.settings().client_settings {
                    redraw_settings(settings);
                }
            }
            SettingsEvent::ArbActivated { arb_valid, .. } => show_arb_valid_until(arb_valid),
            SettingsEvent::VersionUpdate { version_name, is_release, .. } => {
                handle_remote_update(version_name, is_release);
            }
            SettingsEvent::LevManageUpdated => {
                let Some(state) = client.snapshot() else { continue; };
                if let Some(lev_manage) = &state.settings().lev_manage {
                    redraw_leverage_management(lev_manage);
                }
            }
            SettingsEvent::RuntimeStateUpdated => {
                let Some(state) = client.snapshot() else { continue; };
                if let Some(runtime) = state.settings().runtime_state.as_ref() {
                    redraw_runtime_controls(runtime.is_started, runtime.auto_detect_active);
                }
            }
            SettingsEvent::KernelLicenseStateUpdated => {
                let Some(state) = client.snapshot() else { continue; };
                if let Some(license) = state.settings().kernel_license_state {
                    redraw_license_panel(license.paid_version, license.moon_credits);
                }
            }
            SettingsEvent::ProfitStateUpdated => {
                let Some(state) = client.snapshot() else { continue; };
                if let Some(profit) = state.settings().profit_state {
                    redraw_profit_counters(profit);
                }
            }
            SettingsEvent::HyperliquidRequestLimitUpdated => {
                let Some(state) = client.snapshot() else { continue; };
                redraw_hyperliquid_requests_left(
                    state.settings().hyperliquid_requests_left,
                );
            }
            _ => {}
        }
    }
}
```

`SettingsState` stores the latest settings snapshot and small derived fields:
leverage management, runtime state, kernel license/MoonCredits state, profit
counters, HyperLiquid request quota, and arb validity time. Client-originated UI
commands such as MM-orders subscription, emulator ticks, trigger management,
reset-profit, restart-now, and DEX/spot switching are sent through high-level
handles; they are not inbound settings state.

The separate full portable settings snapshot is documented in
[shared configuration](shared_config.md). It is requested in the background and
does not delay `Ready`.

## Requesting Current Settings

Active Lib obtains current settings and the full portable config automatically
after initialization and for each new session after a core restart or reconnect.
Missing snapshots are requested every five seconds until successfully applied;
each request stops once its snapshot arrives. No application recovery loop is needed.

For an additional manual read, use `client.settings().refresh()`. It queues a settings refresh
request and returns immediately. The server answers by sending a
compact settings snapshot; Active Lib applies it, emits
`Event::Settings(SettingsEvent::ClientSettingsUpdated)`, and stores the latest
value in `snapshot().settings().client_settings`.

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

## Sending UI Commands

Regular applications send UI commands through `MoonClient`:

```rust
use moonproto::SpotMarketKind;

client.settings().refresh()?;
if let Some(mut settings) = client
    .snapshot()
    .and_then(|state| state.settings().client_settings.clone())
{
    settings.set_main_take_profit_percent(50.0);
    client.settings().send(settings)?;
}
client.settings().set_mm_orders_subscription(true)?;
client.settings().request_release_update()?;             // release update button
client.settings().request_version_update("MoonBot-7")?;  // test/beta version name
client.settings().switch_dex("Main")?;
client.settings().switch_spot(SpotMarketKind::Crypto)?;
client.settings().restart_now()?;
client.settings().request_kernel_license_state()?;
client.settings().set_triggers_for_markets(["BTCUSDT", "ETHUSDT"], &[1, 7])?;
client.settings().clear_triggers_for_all(&[3])?;
```

`settings().send(...)` sends the complete compact settings snapshot. Normal UI code edits the
latest snapshot received from the server; constructing a fresh
`ClientSettingsCommand::default()` is useful for tests/tools, not for an already
configured terminal session. Normal application code should use the high-level
method names above.

The current core's compact handler forces `auto_start`, `auto_detect_on` and
`strategies_on` to true and `remember_state` to false. It also does not apply
changes to the mirrored `sign_orders` field. Use
[SharedConfig](shared_config.md) to edit those saved preferences. These are
properties of the core's sending path, not restrictions on editing the Rust view.

For strategy start/stop with an explicit checked-state delta, normal UI code
uses `MoonClient`. The runtime owns strategy checked-state and sends only items
whose checked value changed:

```rust
client.strategies().set_checked(strategy_id, true)?;
client.strategies().start()?;
```

`set_mm_orders_subscription` is registry-aware: it records the latest MM-orders
value in the reconnect registry immediately. Before Init it sends nothing; the
one-time Init normally derives the initial MM state from
`InitConfig::subscribe_trades`, or uses this queued value when Init does not
request a trades stream. After Init, this method changes the MM sections without
restarting the trades stream, and reconnect restores the latest value
automatically.

### Version Update

MoonBot **7.72 L6+** reports the release package already prepared by its own
updater through `prepared_release_version` in the retained runtime state:

- `None`: the core does not report this field, or runtime state has not arrived.
- `Some(0)`: no release package is prepared. This does not prove that the core
  has checked successfully or that no newer release exists on the update server.
- `Some(version)`, where `version > 0`: a newer release package is prepared on
  the core; for example, `773` means `7.73`.

```rust
if let Some(snapshot) = client.snapshot() {
    let prepared = snapshot.settings().runtime_state.as_ref()
        .and_then(|state| state.prepared_release_version);
    if let Some(version) = prepared.filter(|version| *version > 0) {
        println!("Core update ready: {}.{:02}", version / 100, version % 100);
    }
}
```

The value arrives with initial runtime state, is included in startup recovery
and reconnect snapshots, and changes through `SettingsEvent::RuntimeStateUpdated`.
The core checks its own platform's release channel and broadcasts changes to
prepared availability. Reading the field performs no network request. It does
not discover named test builds or describe the terminal application's version.
After the user chooses to install the release, call
`client.settings().request_core_update("", true)?`.

### Latest test build

MoonBot **7.73 N8+** checks the latest published test build for its own platform
at startup and hourly. Request an immediate check with
`client.settings().check_test_update()?`. This queues a metadata check; it does
not download or install an update.

Read `snapshot.settings().test_update` after `SettingsEvent::TestUpdateChanged`
and when opening the UI. Its status is `Unknown`, `Checking`, `Ready`, or
`Failed`. `None` means the state has not arrived. For `Ready` with
`latest == None`, show “No new test version” and omit the install action.
`Failed` includes the check error. The last successful `latest` is retained
while checking and after a failed check. Offer installation only in `Ready`.

`latest.version` is the version multiplied by 100 (773 means 7.73),
`latest.suffix` is the test suffix, `latest.display_name()` returns `7.73 N8`,
and `latest.name()` returns the exact install name `MoonBot-N8`.
`latest.archive_mtime` is the archive modification time in Unix seconds (UTC),
or `None` on cores that omit it. The core offers the latest published archive
when its base version is higher, or the base matches and its suffix differs
from the installed build. Suffixes are labels: if N1 was uploaded after N2,
a core on N2 can offer N1. A 7.74 core hides 7.73 N8, while 7.73 N8 can offer
7.74 N1. Clients receiving a raw publication from an older core can use the
same base-version and exact-identity checks.

After the user chooses to install the advertised build:

```rust
// `latest` is the CoreTestVersion selected by the user.
let request_uid = client.settings().request_core_update(&latest.name(), false)?;
```

Observe the addressed result and retained progress described below. Discovery
state is shared by all terminals connected to the core and recovered on
reconnect. Delayed or duplicate discovery messages cannot roll back newer state.
No installation starts automatically after discovery.

### Updating the core

There are two independent update flows:

| Call | Scope | Event |
| --- | --- | --- |
| `request_release_update()` / `request_version_update(name)` | Existing coordinated update, including terminal notifications | `VersionUpdate` |
| `request_core_update(name, is_release)` | Only the connected core; returns its request UID | `CoreUpdateResult` and retained `runtime_state.core_update` |

For a release, use an empty name and `true`; for a named test build, use its name
and `false`. MoonBot 7.73 N6 reports the request identity and current stage:

```rust
let request_uid = client.settings().request_core_update("MoonBot-N6", false)?;
// After SettingsEvent::RuntimeStateUpdated, or when reading the initial snapshot:
if let Some(snapshot) = client.snapshot() {
    if let Some(progress) = snapshot.settings().runtime_state.as_ref()
        .and_then(|runtime| runtime.core_update.as_ref())
    {
        if progress.request_uid == request_uid {
            println!("{:?}: {}", progress.phase, progress.error);
        }
    }
}
```

`CoreUpdatePhase` is `Downloading`, `Preparing`, `Closing`, or `Failed`.
`Failed` carries the core's error text. This state is broadcast to all terminals
and included in the initial snapshot for a client joining the same running
process. Before the first addressed update, `core_update` is `None`. A later
request replaces the previous progress; this is current state, not an event log.

`CoreUpdateResult` is sent only to the requesting terminal. Its `reply_to`
identifies the original request (`None` when correlation was not supplied),
independently of the response packet's own identity. Empty `error` means the
package is ready. Preparation can still fail afterward; observe the retained
stage as well. Neither package readiness nor `Closing` confirms installation.
The restarted process begins without the previous progress: reconnect and
inspect its version to confirm the update. Never launch the terminal's updater
in response to `CoreUpdateResult`.

`request_release_update()` asks the server to start the normal release update
flow. `request_version_update(version_name)` asks for a named beta/test build.

This is a remote-update command, not a passive "current client version"
notification. The two normal UI uses are:

- update button: call `request_release_update()`;
- beta/test install command: call `request_version_update("MoonBot-7")` after
  application-side validation/normalization.

When the server accepts this command, it also broadcasts the update request back
to connected clients. The Rust library does not download or restart the
application; it sends/parses the command and exposes an inbound request as
`SettingsEvent::VersionUpdate`.

Version update, `switch_dex`, and `switch_spot` are typed UI domain commands
and are gated by Init. Low-level diagnostic tools that send the same payload by
hand are responsible for preserving the matching `ServerUpdateSent` side
effect.

Low-level builders remain internal diagnostics/compatibility machinery; normal
applications should use the typed methods above.

### Downloading a Settings Archive

`client.settings().download_settings_snapshot(path)?` downloads the Windows
core's settings ZIP while it continues running. It is a transfer/backup package,
including credentials, rather than the editable safe-share configuration.
Protect the destination accordingly. The destination must not already exist.

The library requests each chunk, retries after two seconds without a reply,
rejects changed/corrupt data, verifies SHA-256, and completes the server's final
transfer handshake. It writes chunks directly to the file without retaining
the whole ZIP or making a second pass over it for hashing. Only one download
per client can be active; the core also permits one active export at a time.

```rust
client.settings().download_settings_snapshot("settings-backup.zip")?;
for event in client.drain_events() {
    if let moonproto::Event::Settings(
        moonproto::state::SettingsEvent::SettingsSnapshotDownloaded { path, result }
    ) = event {
        match result {
            Ok(bytes) => println!("Saved {bytes} verified bytes to {}", path.display()),
            Err(error) => eprintln!("Snapshot download failed: {error}"),
        }
    }
}
```

No progress for five minutes fails the operation, including when the core does
not support snapshots. A failed download or client shutdown can leave a partial
file: use only files whose completion event contains `Ok`. The library does not
extract the ZIP, install a VPS, or modify the source core's connection settings.

### Replacing the Core Key

```rust
client.settings().request_key_change(&current_export, &replacement_export)?;
```

Pass the current and replacement MoonBot key packages. Both package and key
container checksums are validated locally. The core accepts the replacement only
if the current package still identifies its active key, preventing a delayed
request from overwriting a newer key. Only the key changes; endpoint metadata
from the packages is not applied. A core that also connects to another core
rejects this operation and requires a local settings change.

Returning `Ok(())` means queued. There is no success acknowledgement on the old
connection, and this client retains its old key. Persist the replacement package
before requesting the change, then connect a new `MoonClient` with that package
and wait for `Ready` to confirm success. The core keeps running, but its MoonProto
listener restarts and clients must reconnect with the replacement key. Older
cores ignore the request; the library never changes keys locally on that assumption.

### Runtime State

The server sends runtime state after connect and whenever the market runtime,
passive-mode state or Moon Streamer switch changes. Read it from
`snapshot().settings().runtime_state` after
`SettingsEvent::RuntimeStateUpdated`.

```rust
if let Some(snapshot) = client.snapshot() {
    if let Some(runtime) = snapshot.settings().runtime_state.as_ref() {
        set_start_button(runtime.is_started);
        set_auto_detect_indicator(runtime.auto_detect_active);
    }
}
```

`runtime.is_started` is the core market runtime state. `runtime.auto_detect_active`
means automatic detection is active; if it is false, the core is in passive
mode.

To switch AutoDetect/passive mode, send the typed settings intent and wait for
the next runtime-state update:

```rust
client.settings().set_auto_detect_active(true)?;
```

The call does not optimistically mutate local state. The server either changes
the mode or echoes the current runtime state, and the terminal updates after
`SettingsEvent::RuntimeStateUpdated`.

### Moon Streamer

MoonBot **7.73 N2+** exposes the core's own reception and distribution settings:

```rust
use moonproto::state::MoonStreamerSource;
use std::net::Ipv4Addr;

let stream = client.moon_streamer();
let ticket = stream.set_source(MoonStreamerSource::Custom(Ipv4Addr::new(203, 0, 113, 9)))?;
// Independent actions, as needed by the user:
stream.set_receive_enabled(true)?;
stream.set_distribution_enabled(false)?;
stream.refresh()?;
```

`set_source(Common)` selects the common server. `set_source(Custom(ip))` selects
an IPv4 address; `0.0.0.0` is rejected instead of silently meaning Common.
Source selection changes only the source. `use_last_custom_server()` selects the
last custom address reported by the core and returns `StateUnavailable` if none
has been reported. Selecting the current source preserves the connection;
`reconnect()` explicitly reconnects to it without changing the settings.

Each action returns an `EngineActionTicket` immediately. Handle the matching
`Event::EngineAction` using `ticket.matches(&result)`: `result.success` confirms
the core operation, including saving configuration for setters, while
`result.error_msg` reports failures to the initiating client. A save error can
occur after runtime settings changed. Keep displaying confirmed core state;
do not assume an error rolled the setting back. Successful state replies are
retained before completion is emitted. Changes are also broadcast to other
clients. The library does not optimistically change settings or replay stale
choices when reconnecting.

Read `snapshot().settings().runtime_state.as_ref().and_then(|s| s.moon_streamer)` after
`SettingsEvent::RuntimeStateUpdated`. The full state is recovered during Init.
Configuration and activity have distinct meanings:

| Value | Meaning |
|---|---|
| `receive_enabled`, `source` | The configured reception switch and selected source. |
| `receiver.online` | Recent stream traffic from that source, not the configured switch. |
| `receiver.trades_per_second`, `packet_loss_percent`, `max_packet_loss_percent` | Core-sampled receiver rate and loss; loss values are percentages. |
| `receiver.last_packet_status`, `checksum_errors` | Packet diagnostics; an `Ok` status alone does not imply online reception. |
| `distribution_enabled` | Whether distribution from this core is configured ON. |
| `distribution.listener_status` | `NotStarted`, `Listening`, `BindFailed`, or an unknown future status. With distribution enabled, `NotStarted` can mean the core is still loading market data; it is not a bind failure. |
| `distribution.subscribers`, `udp_port` | Current subscriber count and the core-reported port. A port number or listening socket does not prove remote reachability. |
| `distribution.port_ping_seen` | A probe was observed, not a continuous firewall check. |
| `can_configure`, `reception_supported`, `fast_charts` | Core-reported availability and chart-mode context. Configuration commands do not grant a license or change these conditions. |

Call `refresh()` from the application's existing timer, for example every few
seconds while the panel is visible. The SDK adds no background polling for these
diagnostics. `request_subscribers()` explicitly fetches the same display-ready
report as the core's UI, including addresses and resend counts. Read it from
`snapshot().settings().moon_streamer_subscribers` after the matching completion
or `SettingsEvent::MoonStreamerSubscribersUpdated`. `Some("")` is a valid empty
report; `None` means no report has been fetched. Treat reports and diagnostic
samples as stale while disconnected.
Request subscriber details again after reconnect; ordinary `refresh()` does not fetch them.

Enabled reception replaces the core's exchange trade feed when its platform and
chart mode permit it. If the selected streamer stops delivering data, the core
does not automatically switch back to the exchange. Use
`set_receive_enabled(false)` to return to direct exchange reception. Distribution
is controlled separately and does not change the selected source.

On **N1**, the extended state is `None`; retain only the existing
`client.settings().set_moon_stream_enabled(enabled)` control and read
`runtime_state.moon_stream_enabled`. This older call means queued, with confirmed
ON/OFF arriving through runtime state; it has no correlated save-result reply.
Earlier cores report that switch as `None` too. Use advertised state to select
available controls rather than sending the new requests to probe an old core.

`RuntimeStateCommand` is `Clone` and `PartialEq`. Read it with `.as_ref()`;
it is no longer `Copy` because update progress owns its error text. It does not
implement `Eq` because the diagnostics contain floating-point percentages.

### Extreme RAM Savings Mode

On a Linux systemd core running MoonBot **7.73 N7+**, use:

```rust
let ticket = client.settings().set_extreme_memory_mode(true)?;
```

Pass `false` to disable it. The core saves the setting and restarts its service
when the requested mode differs from the running mode. Repeating the current
value does not restart it. The mode restricts the market catalogue and history;
explain these limits before the user enables it.

Match `Event::EngineAction(result)` with `ticket.matches(&result)` to receive
the core's acknowledgement or `error_code` / `error_msg`. Success confirms the
setting and, when needed, the restart request. The service may disconnect before
its reply is delivered, so a missing reply does not establish that the change
failed. After reconnect, read `snapshot.kernel_health().extreme_memory_mode`
for the actual running mode. The SDK does not change this value optimistically
or submit the action again after a timeout or reconnect.
If restarting fails after saving, the choice remains saved for the next start.

### Starting and Stopping the Core

`client.settings().request_core_restart()?` restarts **only the connected core
process**, without downloading or changing its installed version. MoonBot 7.73 N10
supports this on Windows and on Linux when running as its systemd service. The
core uses its normal shutdown/save path and starts with its saved configuration.
In Compact mode this rebuilds the market catalog from the current selection.
Existing shutdown settings, including cancellation of entries on exit when
enabled, still apply.

The call returns a request UID. Match it to
`SettingsEvent::CoreRestartResult { request_uid, error }`: a nonempty error explains
a rejection; an empty error means the restart was accepted. This receipt can be
lost when the core exits. Show a restarting state, keep the client connected, and
wait for reconnection and fresh settings events. Active Lib automatically recovers
both the current settings and the full portable config for the new session.
Authorization can precede core initialization; the library retries missing reads
until valid snapshots arrive, then stops. Do not call `refresh()` to drive recovery.
Show the core as working once fresh state arrives. `ServerRestart` reports a
detected process change, including full reconnections; wait for `IdentityUpdated`
with `snapshot.identity_is_current()` before using the returned version/account.
`Ready` is the first initialization event and does not repeat on every
reconnection. Do not automatically resend the request after a timeout or connection
loss. Normal shutdown can take minutes when external services are unreachable;
keep the restarting state until the connection and current state recover.
The command also works after authorization while exchange initialization is
still pending.

`client.settings().restart_now()?` queues the normal MoonBot restart-now action:
start the market runtime if needed, leave passive mode if needed, and start
checked strategies. The call returns after the intent is queued; the observable
result is a later `RuntimeStateUpdated` event and updated retained state.

`client.settings().request_core_shutdown()?` asks the connected core process to
shut down through its normal close path. The request is ignored while the core
has an active take/sell order, and there is no protocol acknowledgement. It is
an administrative one-shot command; retry only after retained order state shows
that the active take/sell is gone. This is different from
`client.disconnect()`, which stops only the local Rust client.
For deployment, verify that the process actually exited before replacing its
executable; a disconnected client does not prove shutdown. The
[`shutdown_core` example](../examples/shutdown_core.rs) sends this request using
`MOONPROTO_KEY` and a `HOST:PORT` argument; it does not confirm process exit.

### License And MoonCredits State

The server sends license/module/MoonCredits state after connect and when a
client asks for it. Read it from
`snapshot().settings().kernel_license_state` after
`SettingsEvent::KernelLicenseStateUpdated`.

```rust
client.settings().request_kernel_license_state()?;

if let Some(license) = client
    .snapshot()
    .and_then(|state| state.settings().kernel_license_state)
{
    set_paid_badge(license.paid_version);
    set_moon_credits(license.moon_credits, license.moon_credits_hold);
    set_watcher_enabled(license.can_use_watcher);
}
```

`news_valid_until` and `arb_valid_until` are `Option<MoonTime>` values converted
from the wire timestamp at parse time. A missing/invalid timestamp reads as
`None`; application code should compare valid timestamps with `MoonTime::now()`
when it needs an active/expired indicator.

### Profit State

The server sends the current report-profit counters after connect and whenever
its calculated values change.

The library accepts the initial counters while market initialization is still
in progress and retains them in published snapshots. No market subscription or
profit reset is needed to receive them. `None` means no state has arrived;
received counters may legitimately all be zero. Transport replays are rejected
before state application, including repeats that arrive after Init completes.

Read them from `snapshot().settings().profit_state` after
`SettingsEvent::ProfitStateUpdated`:

```rust
if let Some(profit) = client
    .snapshot()
    .and_then(|state| state.settings().profit_state)
{
    show_time_window_profit(profit.rep_total_profit, profit.rep_total_trades);
    show_last_trades_profit(profit.rep_trades_total, profit.rep_count_trades);
}
```

`rep_total_profit` / `rep_total_trades` are the core's configured time-window
profit and row count. `rep_trades_total` / `rep_count_trades` are the configured
last-trades window. These are report-database counters, not account balance and
not a live per-order PnL stream.

Reset either counter through the typed intent and wait for the next
`ProfitStateUpdated` event instead of changing the retained value locally:

```rust
use moonproto::ResetProfitKind;

client.settings().reset_profit(ResetProfitKind::CurrentProfit)?;
client.settings().reset_profit(ResetProfitKind::AllProfit)?;
```

### HyperLiquid Request Quota

HyperLiquid limits action requests per user address. The core sends its latest
remaining count after connect, after each successful quota refresh, and when it
first observes that the quota is exhausted. Read the retained value after
`SettingsEvent::HyperliquidRequestLimitUpdated`:

```rust
if let Some(snapshot) = client.snapshot() {
    set_requests_left(snapshot.settings().hyperliquid_requests_left);

    // For HyperLiquid this legacy AuthCheck field contains the user address
    // expected by the request-purchase page.
    let user_address = snapshot
        .auth_info()
        .map(|auth| auth.btc_address.as_str())
        .filter(|address| !address.is_empty());
}
```

`None` means that the connected core has not published a quota value yet or is
not a HyperLiquid core. The count is core-owned state; terminal code should not
decrement it optimistically from local order activity.

### Leverage Management

Leverage management is a separate settings snapshot, just like in MoonBot. A
terminal normally edits the latest retained leverage settings and sends the
whole snapshot back:

```rust
if let Some(mut lev) = client
    .snapshot()
    .and_then(|state| state.settings().lev_manage.clone())
{
    lev.auto_fix_lev = true;
    lev.fix_lev = 5;
    client.settings().manage_leverage(&lev)?;
}
```

Internal command UID/version fields are not user input. The runtime writes fresh
bookkeeping values when it queues the leverage update.

Leverage-management fields are UI controls, not protocol switches:

| Field | UI meaning |
|---|---|
| `auto_max_order` | Choose leverage whose risk bracket accommodates the positive target position-limit amount from `lev_control`. Does not size orders from free balance. |
| `auto_lev_up` | Allow increases within `auto_max_order`; otherwise that mode only lowers leverage. No independent policy when there is no positive target. |
| `auto_isolated` | Request isolated margin where supported; takes priority if both margin-mode flags are true. |
| `auto_cross` | Request cross margin where supported, when `auto_isolated` is off. |
| `auto_fix_lev` / `fix_lev` | Apply fixed leverage where auto-max is off or the market has no effective positive target, subject to the exchange maximum. |
| `tlg_report` | Send leverage-change reports to Telegram. |
| `lev_control` | Target position-limit amounts, with `def`, K/M suffixes and ticker masks. SharedConfig calls this `trading.auto_lev_control`. |

Fixed leverage and auto-max can coexist for different markets. See the
[leverage policy example](https://github.com/Moonbot-Tech/MoonDoc/blob/main/reference/settings/03-trading-and-leverage.md#how-automatic-leverage-uses-a-target).

Active Lib parses `lev_control` when `LevManage` arrives and applies the
per-market values to retained markets. Terminal code should read
`MarketHandle::max_pos_limit()` for the `MaxPos` column instead of parsing this
text itself. The `def` fallback is not copied into every market; it is available
as `LevManage::default_max_pos_limit()`, matching the core worker model where a
market with `MaxPos = 0` can still use the global fallback.

### Arbitrage Activation

`notify_arb_activation(...)` is the MoonBot arb-valid-until notification path.
Incoming notifications update `snapshot().settings().arb_valid_until_time()` and
emit `SettingsEvent::ArbActivated { arb_valid }`, where `arb_valid` is a
`MoonTime`.

For UI gating, use `snapshot().settings().arb_is_active_now()` or
`arb_is_active_at(now)`. Active Lib exposes the ready boolean/time helpers
instead of making terminal code compare raw wire-day values.

### Chart Trade Emulator

The chart emulator is a normal UI feature, matching MoonBot's pencil
`EmulateTrades` mode. Terminal code builds emulated trade points from drawn
chart points and sends them through `client.emulator()`. The caller uses a
market name or a retained `MarketHandle`; Active Lib resolves the current server
market index internally.

```rust
use moonproto::{EmuPencilPoint, MoonTime};

let Some(state) = client.snapshot() else { return Ok(()); };
let Some(sol) = state.markets().get("SOLUSDT") else { return Ok(()); };

let base_time = MoonTime::now();
let at = |seconds: i64| MoonTime::from_unix_millis(base_time.unix_millis() + seconds * 1000);
let points = [
    EmuPencilPoint::new(base_time, 142.10),
    EmuPencilPoint::new(at(1), 142.05),
    EmuPencilPoint::new(at(2), 142.22),
];

client
    .emulator()
    .send_pencil_prices_for_market(&sol, base_time, points)?;
```

`send_pencil_prices_for_market` follows MoonBot's pencil-trade algorithm: it
starts from the market's current `LastAsk`, converts falling pencil points to
sell ticks, skips points outside the `0..=65535` millisecond command window, and
ignores an empty result. `EmuTradePoint::buy` / `EmuTradePoint::sell` remain
available for explicit low-level tick injection, but chart tools should usually
pass `EmuPencilPoint` values and let Active Lib encode the trade side.

### Trigger Management

Terminal code selects markets by name or by a retained `MarketHandle`; it should
not pass server `mIndex` values. The high-level trigger helpers resolve current
market indexes inside Active Lib when the command is queued:

```rust
client
    .settings()
    .set_triggers_for_markets(["BTCUSDT", "ETHUSDT"], &[1, 2, 3])?;

client
    .settings()
    .clear_triggers_for_markets(["SOLUSDT"], &[7])?;

client.settings().set_triggers_for_all(&[1])?;
client.settings().clear_triggers_for_all(&[1, 2])?;
```

The hidden raw-index helper exists only for protocol diagnostics and parity
tests.

Inbound listing notifications are internal to the active library. They force an
immediate listing refresh, but they are not emitted as settings events. User
code gets the listing signal from the market domain only after the refreshed
market list actually inserts new markets:
`Event::Markets(MarketsEvent::NewMarketsAdded { names })`.

Normal application code does not parse inbound UI packets directly. It reads the
applied `SettingsState` and sends changes through the typed `client.settings()`
handle.

## ClientSettings

`ClientSettingsCommand` is the compact live settings snapshot. It contains sell settings,
stop/trailing/take-profit settings, iceberg flags, order-ownership marker flag, coin
blacklist fields, manual strategy id, stop-market settings, AutoStart settings,
fixed-sell button presets, multi-order join mode, and `ArbConfigCompact`.

Normal UI code clones the retained snapshot, changes the fields behind one UI
page/control, and sends the whole snapshot back:

```rust
if let Some(current) = &snapshot.settings().client_settings {
    let mut settings = current.clone();
    settings.set_main_take_profit_percent(25.0);
    settings.use_g_take_profit = true;
    settings.g_take_profit = 2.5;
    client.settings().send(settings)?;
}
```

Useful helpers:

| UI area | API |
|---|---|
| Main sell / scalp / fixed-sell display value | `effective_take_profit_percent()`, `set_main_take_profit_percent(...)`, `set_scalp_take_profit_percent(...)` |
| Six fixed sell buttons | `fixed_sell_presets()`, `fixed_sell_preset_percent(slot)`, `selected_fixed_sell_slot()`, `selected_fixed_sell_percent()`, `set_selected_fixed_sell_slot(...)`, `set_fixed_sell_preset_price(...)` |
| Temporary blacklist rows | `temp_blacklist_entries()` returns symbol + `Duration`; `set_temp_blacklist_entries(...)` accepts symbol + `Duration` |
| Multi-order sell join combo | `JoinSellKind`, `join_sell_mode()`, `set_join_sell_mode(...)` |
| AutoStart settings page | `auto_start_config()`, `set_auto_start_config(...)`, `update_auto_start_config(...)` |
| AutoStart recovery/session page | `auto_start_config2()`, `set_auto_start_config2(...)`, `update_auto_start_config2(...)` |

### Global Blacklist And TempBL

The global coin blacklist and `TempBL` are core-wide "do not buy" controls.
They block new strategy entries for matching coins. They do not block selling
or closing positions that already exist.

- The global blacklist remains active until settings change. Edit
  `use_coins_black_list` and `coins_black_list_text`.
- `TempBL` stores a remaining duration per symbol. Read rows with
  `temp_blacklist_entries()`.
- `set_temp_blacklist_entries(...)` replaces the complete TempBL list. Include
  every row that must remain, then send the edited settings snapshot.

```rust
use std::time::Duration;

let Some(mut settings) = client
    .snapshot()
    .and_then(|state| state.settings().client_settings.clone())
else {
    return Ok(());
};

settings.set_temp_blacklist_entries([
    ("ETHUSDT", Duration::from_secs(6 * 60 * 60)),
    ("SOLUSDT", Duration::from_secs(60 * 60)),
]);
client.settings().send(settings)?;
```

Per-strategy `CoinsWhiteList` / `CoinsBlackList` are different: they affect only
that strategy and are edited through its typed strategy object or
`StrategyEditor`.

Common settings controls:

| UI meaning | Suggested control | Fields/helpers |
|---|---|---|
| Main take-profit target | numeric percent input/slider | `set_main_take_profit_percent(...)`, `set_scalp_take_profit_percent(...)`, `effective_take_profit_percent()` |
| Fixed-sell mode | segmented control or toggle | `fixed_sell_mode`, fixed-sell read/set helpers; helpers keep `fixed_sell_price` synchronized like MoonBot `UpdateFixedButtons` |
| Stop-loss / trailing / global take-profit | numeric percent inputs + enable checkbox | `price_drop_level`, `trailing_drop`, `trailing_stop`, `use_g_take_profit`, `g_take_profit` |
| Panic-on-price-drop protection | checkbox | `panic_if_price_drop` |
| Emulator mode | checkbox/toggle | `emu_mode` |
| Buy/sell iceberg flags | two checkboxes | `buy_iceberg`, `sell_iceberg` |
| Order ownership markers | display; edit through SharedConfig | `sign_orders` mirrors `trading.orders_control.sign_orders`; the current compact handler does not apply edits |
| Global coin blacklist | multiline/token text editor + enable checkbox | `coins_black_list_text`, `use_coins_black_list` |
| Exclude blacklist from market delta | checkbox | `client.settings().set_exclude_blacklisted_markets_from_exchange_delta(...)` |
| Temporary coin blacklist | editable table | `temp_blacklist_entries()` / `set_temp_blacklist_entries(...)` with normal Rust `Duration` values |
| Manual strategy override | checkbox + strategy selector | `use_manual_strategy`, `manual_strategy_id` |
| Full balance/position sizing checks | checkbox | [`free_position_check`](https://github.com/Moonbot-Tech/MoonDoc/blob/main/reference/settings/03-trading-and-leverage.md#tradingsection-free-position-check); not orphan-position cleanup |
| Supported exchange-side market stops | checkbox | [`use_stop_market`](https://github.com/Moonbot-Tech/MoonDoc/blob/main/reference/settings/03-trading-and-leverage.md#tradingsection-use-stop-market); platform and order conditions apply |
| V-Stop price offset | numeric input in half-percent units | [`vol_drop_level`](https://github.com/Moonbot-Tech/MoonDoc/blob/main/reference/settings/03-trading-and-leverage.md#tradingsection-vol-drop-level); 7 means 3.5%, not a volume-drop percentage |
| Multi-order join-sell mode | combo/segmented control | `JoinSellKind`, `join_sell_mode()`, `set_join_sell_mode(...)` |
| Arbitrage display options | platform checklist + display toggles | `arb_config.is_wanted(...)`, `set_wanted(...)`, `wanted_platforms()`, plus display flags |
| AutoStart pages | settings sub-panels | `auto_start_config()`, `auto_start_config2()` typed views |

The arb platform mask is deliberately exposed through `ArbPlatformCode`
helpers, not as a public `[bool; 256]` table. UI code should label and edit
platform rows by code/metadata instead of indexing a raw protocol byte.

`fixed_sell_price` is not the best source for drawing the selected fixed-sell
button: MoonBot derives the active fixed price from the selected fixed-sell
preset after applying settings. Use the fixed-sell helpers for UI display and
edits; setter helpers keep `fixed_sell_price` synchronized.

`x_sell`, `x_tmode`, and `x_sell_scalp` are preserved field names from the
MoonBot settings snapshot. Prefer the take-profit helpers above in UI code:
they write the same fields while hiding the historic `x_tmode` scale flag and
the scalp-mode `x_sell=0` convention.

`set_exclude_blacklisted_markets_from_exchange_delta` is local Active Lib
policy, not a server setting field. When enabled, markets whose currency appears
in `coins_black_list_text` are skipped from `MarketsState::global_deltas()`
exchange-delta aggregation.

AutoStart is stored on the wire as two fixed compact blobs, but Active Lib keeps
that detail inside the retained settings snapshot. Normal UI code edits typed
views:

```rust
if let Some(current) = &snapshot.settings().client_settings {
    let mut settings = current.clone();
    settings.update_auto_start_config(|auto| {
        auto.auto_stop_on_ping = true;
        auto.ping_level = 500; // exchange-response milliseconds
        auto.restart_after_ping = true;
        auto.restart_ping_time = 3; // minutes before resuming trading
    });
    settings.update_auto_start_config2(|auto| {
        auto.restart_on_market = true;
        auto.rs_hours = 6;
    });
    client.settings().send(settings)?;
}
```

The hidden wire blobs are preserved for exact roundtrip and version
compatibility when the typed views are written back.

For the four startup preferences forced by the compact path, edit full shared
configuration instead:

```rust
let mut config = client.settings().build_shared_config()?;
config.trading.auto_start.remember_state = false;
config.trading.auto_start.auto_start = false;
client.settings().send_shared_config(&config)?;
```

Compare the returned state as described in [shared configuration](shared_config.md).

### AutoStart

`AutoStartConfig` and `AutoStartConfig2` are the core's unattended-operation
policy, not client-side timers:

| Policy | Fields |
|---|---|
| Start automatically, restore the previous mode, enable detection, and start checked strategies | `auto_start`, `remember_state`, `auto_detect_on`, `strategies_on` |
| Restrict operation to a daily time window | `work_time`, `work_time_from`, `work_time_to` |
| Install updates automatically and optionally wait for sells to finish | `auto_update`, `dont_wait_sells` |
| Stop on the trade-count loss window from completed-trade and report results; optionally close positions | `auto_stop_if_loss`, `auto_stop_loss`, `stop_trades`, `sell_if_loss` |
| Stop by loss in the hourly window, using opening time and the counter-reset boundary | `auto_stop_if_loss_hours`, `auto_stop_hours_val`, `stop_hours`, `stop_hours_trades` |
| Stop on one-hour BTC/market delta thresholds | `panic_btc`, `panic_btc_delta`, `panic_btc_delta_up`, `panic_market`, `panic_market_delta` |
| Stop, close positions, or resume trading after API-error/response-time recovery | `auto_stop_on_errors`, `errors_level`, `sell_all_on_errors`, `restart_after_err`, `restart_err_time`, `auto_stop_on_ping`, `ping_level`, `sell_all_on_ping`, `restart_after_ping`, `restart_ping_time` |
| Exclude emulator trades from stop/loss accounting | `ignore_emulator` |
| Resume trading after market deltas return to the configured range | `restart_on_market`, `btc_higher_than`, `btc_lower_than`, `market_higher_than` |
| Listing/session policy | `show_old_listing`, `reset_session`, `rs_hours`, `max_session_cap` |
| Cancel remaining entry orders and pending entries on normal core exit | `cancel_buys_on_exit` (N2+) |

`restart_err_time` and `restart_ping_time` are **minutes** before resuming
trading, not seconds or process-restart timers. `errors_level` is a smoothed
API-error score (GUI 1..5); `ping_level` is exchange-response time in
milliseconds (GUI 100..2000), not terminal-to-core RTT. Both settings
representations use the same units. Compact `*_than` field names correspond to
the historical `*_then` spelling in SharedConfig; neither API name changes.

Edit the compact views through `update_auto_start_config(...)` and
`update_auto_start_config2(...)`, retaining the other values. Use SharedConfig
for the startup preferences described above. Detailed loss windows, working
hours and recovery conditions are in
[startup and protection](https://github.com/Moonbot-Tech/MoonDoc/blob/main/reference/settings/01-startup-and-protection.md).

### Entry Cancellation On Core Exit

`AutoStartConfig2.cancel_buys_on_exit` is OFF by default. When enabled, normal
shutdown of the core cancels its own manual and strategy entries, including the
unfilled remainder of partial entries, and removes pending entries from restart
recovery. Closing a separate terminal or relogging does not trigger this action.
This setting does not close existing positions.

Edit a fresh compact settings snapshot with
`settings.update_auto_start_config2(|cfg| cfg.cancel_buys_on_exit = true)` and
send it through `client.settings().send(&settings)`. Or use the full configuration:

```rust
let mut config = client.settings().build_shared_config()?;
config.trading.auto_start_2.cancel_buys_on_exit = Some(true);
client.settings().send_shared_config(&config)?;
```

The full format distinguishes an omitted old setting (`None`) from explicit
OFF (`Some(false)`) and ON (`Some(true)`). Re-serializing an old full snapshot
keeps the field absent, so it does not reset the core's current choice. A fresh
offline default is `Some(false)`. Compact/full broadcasts follow the usual
receive-order overlay rule when building the next full edit.

## Pending Deduplication

Some UI commands intentionally collapse older pending commands before they are
sent, while others always keep the latest user action as a distinct command:

| Command | Pending behavior |
|---|---|
| `send_settings` | Only the latest pending settings snapshot is kept. |
| leverage-management settings snapshot | Only the latest pending snapshot is kept. |
| `set_mm_orders_subscription` | Rapid live subscribe/unsubscribe commands are queued as distinct commands. The reconnect registry still remembers the latest desired value. |
| `switch_dex` | Switch commands are queued as distinct commands. |
| `switch_spot` | Switch commands are queued as distinct commands. |

This matters for UI code that can emit rapid changes: settings and leverage are
"latest wins"; MM-orders, DEX, and Spot commands preserve the user's command
sequence.

## Chart Alerts And Chart Text

Chart alerts and chart text are core-owned UI facts, not settings. Use
`client.chart_alerts()` for chart-alert user edits, `client.chart_text()` for
the currently visible chart-text request, and the matching snapshot domains for
retained state.

Chart-alert objects are authoritative on the core side. The terminal sends an
armed object snapshot when the user creates/changes an alert, sends delete when
the object is removed, and asks for a snapshot after reconnect or screen reload:

```rust
let Some(state) = client.snapshot() else { return Ok(()); };
let Some(market) = state.markets().get("BTCUSDT") else { return Ok(()); };

client
    .chart_alerts()
    .upsert_for_market(&market, obj_uid, object_blob)?;

client
    .chart_alerts()
    .delete_for_market(&market, obj_uid)?;

client.chart_alerts().request_snapshot()?;
```

Inbound accepted alert objects are exposed as `Event::ChartAlert` and retained
in `snapshot().chart_alerts()`. The blob is the accepted chart-object binary
snapshot; UI code that owns the chart-object editor can load it into its local
object model.

Chart text rows are also built by the core. When a chart becomes fullscreen or
changes market/filter needs, tell the runtime which rows are wanted:

```rust
client
    .chart_text()
    .set_visible_market_for_market(&market, need_filters, need_debug_lines)?;

client.chart_text().clear_visible_market()?;
```

`Event::ChartText` arrives only after the core has built ready strings.
It is a full replacement for the currently requested market. If the user has
already switched the fullscreen chart, the late snapshot is ignored. The latest
accepted value is available from
`snapshot().chart_text().get("BTCUSDT")`.

The latest chart-text choice, including an explicit clear, is restored after
reconnect. Rows from the previous core session are cleared while fresh text is
awaited; the application does not need to reselect the chart.

## Manual Entry Price Corrections

`Event::EntryPriceCorrection` reports the market name, requested manual price,
and the exchange's lower/upper price boundaries (`0` means no boundary on that
side). The core emits this when a manual entry or amendment actually reaches a
boundary. It is a transient market-level hint, not an order acknowledgement;
there is no order ID in the notification.

The core broadcasts these hints on a best-effort basis, normally at most once
per two seconds across all markets. An application can highlight the affected
chart briefly (MoonBot uses three seconds). The SDK adds no timer or retained
notice list. Authoritative order prices still come from normal order updates.

## Ubuntu Updates on the Core's VPS

`client.settings().linux_update(action, revision)` reads the saved update status
or starts/cancels maintenance. `LinuxUpdateAction::GetState` with revision `0`
only reads status; it does not run APT. `Start` and `Cancel` use the revision
displayed to the user when they chose the action.

The returned request UID is echoed in
`SettingsEvent::LinuxUpdate { reply_to, error, state }`. An empty `error` means
the action was accepted; completion is reported by subsequent state changes.
Unsolicited state changes have `reply_to = 0`. The retained value is
`snapshot.settings().linux_update`. The event carries the full state even before
`Ready`, so an application can show recovery while exchange login is pending.
The normal startup failure contract still applies: after `ConnectFailed`, the
application creates a new client for another connection attempt. A client that
has already reached Ready keeps reconnecting across core/VPS restarts. An early
Linux status event does not make an unsuccessful trading Init ready or extend
its deadlines.

`host_id` identifies the VPS: several cores on one host share one operation.
`count = -1` means no package-check result yet; `checked` and event `utc` values
are Unix seconds. `severity` is `critical`, `noncritical`, `unknown` or `none`.
Keep `check_error` and `severity_error` visible alongside an older saved result.
`phase`, `detail`, `cores`, `progress` and `events` describe preparation,
installation and recovery. Progress fields are strings; status revisions can
increase without a phase change.

Start affects all MoonBot instances on that VPS: preparation stops new entries
and cancels pending entries, preserving positions and exits. Installation can
restart cores and the VPS. Cancel is available during preparation; previously
cancelled entries are not recreated. The SDK sends these actions only when the
application calls them. Reconnect requests fresh status automatically; use a
fresh session response before enabling action buttons.

## Low-Level Parsing

Inside the owned `MoonClient` runtime, UI payloads are parsed and applied to
`SettingsState` automatically for known, supported UI commands. Applications
normally read the resulting snapshot/events and do not instantiate protocol
state machinery themselves.

Unknown/future UI payloads are diagnostic forward-compatibility cases. The
active runtime ignores them: they do not mutate `SettingsState` and do not emit
`Event::Settings`.

`ClientSettingsCommand` is tolerant to old append-only settings snapshots:
missing optional tail fields keep the current settings fallback when possible.
Malformed UTF-8 strings remain a parse-failure path.

# Lifecycle Events

`LifecycleEvent` reports connection state and critical transport conditions.
The library initializes the connected market automatically. After a core process
change it checks the core's identity before restoring subscriptions or sending
queued application commands. For the same market, normal reconnect restores the
existing state. A different currency, exchange or DEX triggers a fresh initialization
inside the same `MoonClient`; no new key or manual reconnect is needed.

## Enum

```rust
pub enum LifecycleEvent {
    Connecting,
    Connected { fresh: bool },
    Ready,
    MarketChanged { previous: Arc<ServerInfo>, current: Arc<ServerInfo> },
    InitStepCompleted { step: &'static str, elapsed_ms: u64 },
    ConnectFailed { error: ConnectError },
    Disconnected,
    Reconnecting,
    BindFailed { consecutive_failures: u32 },
    ServerRestart,
}
```

## Handling

```rust
use moonproto::LifecycleEvent;

for event in client.drain_lifecycle_events() {
    match event {
        LifecycleEvent::Connecting => ui_status("connecting"),
        LifecycleEvent::Connected { fresh: true } => ui_status("connected"),
        LifecycleEvent::Connected { fresh: false } => ui_status("reconnected"),
        LifecycleEvent::Ready => ui_status("ready"),
        LifecycleEvent::MarketChanged { .. } => clear_old_chart_selection(),
        LifecycleEvent::InitStepCompleted { step, .. } => show_init_step(step),
        LifecycleEvent::ConnectFailed { error } => show_connect_error(error),
        LifecycleEvent::Reconnecting => ui_status("reconnecting"),
        LifecycleEvent::ServerRestart => ui_status("server restarted"),
        LifecycleEvent::Disconnected => ui_status("disconnected"),
        LifecycleEvent::BindFailed { consecutive_failures } => {
            show_network_alert(consecutive_failures);
        }
    }
}
```

## Semantics

| Event | Meaning | Application action |
|---|---|---|
| `Connecting` | A handshake attempt has started. | Update connection indicator. |
| `Connected { fresh: true }` | First successful authorization for this `MoonClient` runtime. | UI status; wait for `Ready` before treating Active Lib state as initialized. |
| `Connected { fresh: false }` | Re-handshake after reconnect. | UI only; the library refreshes stale indexes after a changed `PeerAppToken`, refreshes markets, restores saved subscriptions, and requests a fresh canonical order snapshot. |
| `Ready` | `MoonClient` initialized and published the current market snapshot, including after a market change. | Show the fresh market. Settings follow through their usual retained-state events. |
| `MarketChanged` | The same core selected another market universe. The old snapshot is invalidated and the library is rebuilding its state. | Discard old chart selections and wait for `Ready`. |
| `InitStepCompleted { step, elapsed_ms }` | One mandatory startup step finished; `elapsed_ms` is cumulative wall-clock time, not the duration of that single step. For the init-spine steps it counts from transport authorization; for the final `StartupSnapshot`/`StartupEvents` steps it counts from runtime startup, so it also includes connect/handshake time. Current cold-init steps: `BaseCheck`, `AuthCheck`, `GetMarketsList`, `UpdateMarketsList`, `StrategySchema`, `CoreStartupState` (when supported by the core), `PostInitFlush`, `StartupSnapshot`, or `StartupEvents`. | Optional progress display/diagnostics only. |
| `ConnectFailed { error }` | Background `MoonClient` startup failed. | Show the error and create a new client when the user retries. |
| `Reconnecting` | Traffic was silent long enough to trigger soft reconnect. | UI only. |
| `ServerRestart` | Server process identity changed, including a core-side market change. | UI only; the library checks the new market before deciding between restoring subscriptions and fresh initialization. |
| `Disconnected` | Explicit shutdown through `client.disconnect()`. | Treat the client as finished. |
| `BindFailed` | UDP bind failed across the full port-rotation range for at least 15 seconds; repeat events are throttled to about 50 seconds. | Show OS/network permission or port exhaustion alert. The library keeps retrying. |

## State Flow

```text
Base
  -> Connecting
  -> Connected { fresh: true }
  -> Ready
  -> [running]
  -> Reconnecting
  -> Connecting
  -> Connected { fresh: false }
```

## Live Startup Status

`InitStepCompleted` is the low-frequency lifecycle signal for completed gates.
While a large Sliced response is still arriving, applications can poll
`client.startup_status()` from their existing UI/status update loop:

```rust
let status = client.startup_status();

show_startup_status(
    status.state,
    status.current_step,
    status.elapsed_ms,
    status.received_sliced_bytes,
    status.receive_rate_bytes_per_sec,
    status.idle_for_ms,
    status.current_local_udp_port,
    status.current_port_sent_packets,
    status.current_port_received_packets,
);
```

The snapshot also contains completed steps, active Sliced transfer/block
counts, duplicate blocks, whole-step retries, reconnect count, RTT, PMTU, and
the core's server-to-client delivery estimate. It also reports the current and
previous local UDP ports, physical packet counts for the current socket, and
the final send/receive counts captured before the latest automatic port change.
RTT is optional until a valid Ping arrives. A received zero is `Some(0)`, not
missing telemetry; it can mean rounding or an initial value at the core.
The core may see different external ports when NAT remaps these local ports.
These transport-wide counters describe the connection, not necessarily the
response awaited by `current_step`, and never extend that step's deadline. The
snapshot is passive and available in regular builds; packet tracing and the
`diagnostics` feature are not required.

There is deliberately no single percentage for the whole Init sequence. The
strategy schema may overlap the sequential market requests, and the combined
response size is not known before the Sliced datagrams arrive. Current step,
received bytes/rate, active block counts, and time since useful progress are
truthful signals; a fabricated global percentage is not.

The protocol owner publishes this snapshot at a bounded rate. Polling it does
not install a packet callback or add logging/locking to each received datagram.
After `Ready`, startup transfer totals are frozen. The state can still move to
`Reconnecting` and back to `Ready` if the established transport drops.

Socket packet and byte counters remain live after `Ready`:
`current_port_sent_bytes` and `current_port_received_bytes` count actual UDP
payload bytes, including retransmissions, service packets and rejected incoming
datagrams, but excluding IP/UDP headers. They describe this client socket only.
They reset on socket replacement; `sent_bytes_before_last_port_change` and
`received_bytes_before_last_port_change` preserve the previous socket's final
totals. A protocol handshake without socket replacement does not reset them.
To display traffic rate, divide the byte difference between two snapshots by
elapsed time. Restart the measurement when `local_port_change_count` changes.
Publication is normally every 250 ms; polling faster cannot improve resolution.

`ServerRestart` is emitted during a successful handshake when the peer app token
changes, including a full Hello after the previous transport session was lost.
It detects the process change; it does not confirm that the core has finished
initializing or that its new version has been read.

### Fresh Version And Account After Restart

Keep the existing `MoonClient` when restarting or updating the same core.
The library refreshes both server version and account metadata and publishes
`Event::IdentityUpdated` after publishing the associated snapshot:

```rust
if matches!(event, moonproto::Event::IdentityUpdated) {
    if let Some(snapshot) = client.snapshot() {
        if snapshot.identity_is_current() {
            // These two values have been obtained from the same current process.
            use_core_identity(snapshot.server_info(), snapshot.auth_info());
        } else {
            show_identity_refresh_pending();
        }
    }
}
```

During refresh, `identity_is_current()` is false and `auth_info()` is `None`.
The previous server description may remain visible, but must not confirm an
update. Failed, missing or malformed replies retry at the normal request
interval; `startup_status().state` stays `Reconnecting`. A successful refresh
publishes the complete version/account pair together. Re-read the snapshot on
`IdentityUpdated`, including the transition to an unknown account, and update
the application's account grouping. The flag describes identity metadata,
not connectivity or the freshness of every balance row; balances have their
own events. An account ID of zero or an empty account string remains unknown,
even in a freshly received reply; never substitute an ID from the previous process.

For an update initiated by the terminal, wait for the refreshed identity after
the core returns and compare its version/build suffix with the requested target.
`Connected { fresh: false }` alone is insufficient. Do not replace the client
just to re-read the version: replacing it discards its retained trade history.
For the same market, history and subscription intent are preserved. A changed
exchange, quote currency, DEX or prediction market still produces `MarketChanged`
and the existing fresh initialization; handle that case separately.

If an internal parser/dispatch bug panics while applying one incoming payload,
`MoonClient` logs the error, drops that payload, clears unpublished event/action
buffers, and keeps the runtime alive. This keeps an unexpected bad packet from
turning into a full terminal reconnect. A broader runtime-loop panic outside the
per-payload boundary is still guarded by a last-resort rebuild/reconnect path,
but normal domain dispatch is isolated at payload scope.

`Ready` is not a "all background data is fully loaded" barrier. It waits for
the mandatory init spine: authorization, BaseCheck/AuthCheck, markets list with
the initial server-index map, price refresh, strategy schema, and the post-init
send flush. The schema request can overlap the market/price requests, but
`Ready` is still emitted only after the schema is applied. Replies to the queued
order/settings/balance/local-strategy resync, retained 5m candles, CoinCard
candles, transfer assets, stream packets, and later refreshes report their own
domain events and may arrive after `Ready`. Startup-safe news and runtime/license
state may instead arrive before `Ready`.

## Callback Cost

Regular applications receive lifecycle events from `MoonClient` through the
configured `MoonEventSink`. The default queue adapter exposes
`drain_lifecycle_events` / `try_recv_lifecycle_event`; callback integrations can
post lifecycle events directly into the host UI loop. Low-level protocol
diagnostics have their own hidden hooks; they are not the normal desktop/UI
integration path.

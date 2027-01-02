# MoonProto Tests

## MoonBot 7.74 F6 full profile

- Check the UTC recording boundary and timestamps of both saved strategy edits.
- Reject hide and restore requests from a different report database. The observer
  must receive no refusal and see the original row visibility in its alive map.
  Match valid changes by batch UID, epoch and selection.
- Check separate receipts for two Start commands and for Stop. Only the originator
  should receive a receipt. Both clients verify the running state separately.
- Keep a folder named `Empty/Child` distinct from the nested path `Empty` → `Child`
  across a rename, deletion and cold reconnect. Also check an empty quoted folder.

## N11 Currency and Stop Confirmation Gates

Full FireTest requires saved strategy-edit history and an addressed stop-loss
receipt from the core. An ordinary order update cannot confirm `set_stop_loss()`.
The deterministic tests include a lost request followed by delayed matching stop
updates, supersession, disconnect, and the same byte fixture produced on Windows
and Linux.

MoonShot requires a running market with AutoDetect enabled. On a passive test
core, the full emulator profile switches AutoDetect on only if both clients
confirm emulation, stopped strategies and no checked rows. It restores passive
mode after the strategy checks, including on assertion failure.

The full `RestartNow` scenario uses the active strategy IDs reported by MoonBot
7.73 N12 and later. Both clients must see the test strategy start and then
leave the active set before FireTest deletes it. A checked box alone cannot
confirm either transition.

On a separate spot test core with emulation enabled, run
`spot_currency::fire_test_spot_currency_switch` in `fire_test` explicitly with
`--ignored --exact --nocapture --test-threads=1`. It checks an unchanged currency,
refusal while a test BUY is active, USDT to USDC and back, automatic restoration
of two clients, a late client, fresh settings/catalogue, and rejection of an old
chart's order. It cancels its own virtual BUY and restores USDT. Use the private
`MOONPROTO_FIRETEST_CONFIG` for that instance; the full futures profile uses its
own separate configuration.

The test suite is split by the layer it protects. Do not treat all tests as
application examples: some are intentionally low-level protocol guards.

## Public Pipeline Tests

- `integration_smoke.rs` is the small live `MoonClient` happy-path smoke test.
  It uses the same shape a desktop app should use: start `MoonClient`, wait for
  `LifecycleEvent::Ready`, read snapshots/events, then disconnect.
  Balance refresh waits for a full balance snapshot; a session-profit event is
  not that snapshot, and a received zero account balance is valid.
- `fire_test.rs` is the live health/stress gate. It also uses the public
  `MoonClient` path, but it enables diagnostics and destructive scenarios to
  prove protocol recovery, retained state, and CPU gates. It is not a sample app.
  The full profile requires a confirmed balance snapshot under packet loss.
  During the final outage only client A must lose confirmation. On recovery
  both clients must receive fresh confirmations without a manual refresh.
  Health checks require a received extreme RAM savings indicator. Packet tests
  cover both mode values with and without memory telemetry, unchanged ACK
  positions, snapshot/event delivery, client isolation and hard-session reset.
  Both profiles require a startup report-profit event and retained profit state
  on the public `MoonClient` path; the full profile also requires them on both
  primary clients before mutation tests. Zero profit counters and a received
  zero-millisecond RTT are valid. Missing startup profit or Ping telemetry fails
  the health gate.
  Both profiles require prepared-release availability from a MoonBot 7.72 L6+
  core, including the passive runtime-state echo. Full checks compare it across
  both clients and after reconnect. Zero means no prepared package and is valid.
  Unit tests cover older cores without the field, incomplete/future tails,
  startup recovery and live replacement of the retained value.
  Full order-flow checks also cancel a BUY and a pending order through
  `trade().cancel_all_buys()` while preserving a SELL exit on both clients.
  Shared-config mutation/restore checks include both compact/shared trading
  flags; unit tests force compact-before-full and full-before-compact ordering.
  Recovery regressions cover repeated resend payloads, raw timestamp changes,
  sequence wrap, cache eviction, session resets, and recovery on a duplicate.
  Order-flow checks require the filled buy and subsequent sell on both clients.
  They do not require every intermediate phase event: a newer sell state can
  supersede the buy-completed snapshot. A deterministic regression checks delayed
  and duplicate buy-completed snapshots without rolling back the retained fill.
  The filled position also receives an absolute SL change. The test requires a
  fresh core confirmation, checks that both clients retain all other stop
  settings unchanged, then restores the original settings.
  Strategy mutation/restore must appear as two edits in the N11 core history.
  An explicit compatibility run can set
  `MOONPROTO_FIRETEST_EXPECT_HISTORY_UNAVAILABLE=1`; it requires an unavailable
  result instead and does not count as live verification of N11 history.
  Both profiles queue two manual volumes/deltas refreshes before waiting for
  either reply. Each request UID must complete once, in either order, on a
  client with no trade, orderbook, or candle subscription. Every retained market
  must receive finite values, the response must contain nonzero core volumes
  and deltas, and refreshes must leave subscriptions unchanged. Startup must not
  fetch these statistics automatically.
  The full profile also requires two manual strategy-list refreshes (MoonBot
  7.72 L7+). It verifies matching request completions, retained state before the
  success event, unchanged list/order dates, subscriptions and initialization.
  `fire_test_strategy_snapshot` runs that gate separately;
  `fire_test_strategy_snapshot_unsupported` targets an older Windows core and
  requires error 400 with the retained list preserved. Do not run this probe
  against unpatched older Linux cores: unknown Engine requests can crash them.
  An empty startup news history is valid: the health gate requires the history
  event and applied tags, not a positive number of news records.
  On a Windows core with settings-archive support, enable the additional full
  gate with `MOONPROTO_FIRETEST_SETTINGS_SNAPSHOT=1`. It downloads two ZIPs in
  sequence through the public API, verifies
  completion/checksums/file sizes, and confirms that the source still serves
  settings without changing subscriptions. Successful confidential test ZIPs
  are deleted. Set `MOONPROTO_FIRETEST_SNAPSHOT_DIR` to choose their directory;
  otherwise the OS temporary directory is used. Failed transfers can leave a
  partial file there. The focused case is
  `core_management::fire_test_settings_snapshot`. This gate is explicit because
  the core currently implements archive creation only on Windows; the ordinary
  full profile remains usable against Linux cores.
  FireTest does not install versions or rotate the live server key. Those
  destructive actions are protected by local wire/dispatch regressions:
  unchanged legacy update bytes/events, targeted success/error isolation,
  command-specific version gating, encrypted sends, and original key-container
  checksums. Snapshot regressions cover reordering, repeats, unrelated transfer
  IDs, corrupt/changed/truncated data, timeout and destination preservation.

`fire_test_test_update_discovery` targets MoonBot 7.73 N8. It manually checks
test-build metadata, compares the result on two connected clients and a late
client, and never requests installation. Run it with
`cargo test --features diagnostics --test fire_test fire_test_test_update_discovery -- --ignored --nocapture`.
Local regressions cover the Delphi wire fixture, truncated/invalid input,
pre-initialization encrypted delivery, reordering, duplicates, startup recovery,
client isolation, session reset, and the encrypted check request.

`core_management::fire_test_core_restart` requires a dedicated MoonBot 7.73 N10+
test core and `allow_mutation=true`. One of two clients requests a process restart.
Both clients must detect the restart, reconnect, refresh their identity and both
settings snapshots, retain trade history, apply a newer strategy schema revision
and receive a full strategy list. Neither client requests a manual refresh.
Run it separately from the full profile:

```powershell
cargo test --release --features diagnostics --test fire_test core_management::fire_test_core_restart -- --exact --ignored --nocapture
```

To reproduce a strategy snapshot request arriving before the new process
passes authentication, run the offline runtime test without a live core.

```powershell
cargo test --lib restart_resumes_early_strategy_request
```

## Runtime / Protocol Unit Tests

Settings-recovery regressions cover a slow core restart, missing or malformed
replies, either snapshot arriving first, duplicate replies, session changes,
independent clients, retained-state replacement and stopping reads after recovery.

Application-identity regressions cover the ordinary settings/reply path,
per-client IDs, UTF-8 comments, session replacement, repeated settings, the
transport retry budget of ten, and no early or malformed-message reply.

Server-log regressions exercise all three levels through AES-GCM, with and
without compression, both standalone and grouped delivery, replay suppression,
plaintext rejection, and truncated payloads. Subscription tests verify severity
negotiation at Init and after reconnect. FireTest prints each received log's level.

`fire_test_core_update_progress` targets a dedicated MoonBot 7.73 N6 test core.
It requests a randomly named missing beta build, checks that only the requester
receives its correlated error, both clients retain the failure, and a late
client recovers the same state. It requires `allow_mutation=true`: the core's
normal named-update path enables beta acceptance, which this probe leaves enabled.
It does not install a package. Run it with
`cargo test --features diagnostics --test fire_test fire_test_core_update_progress -- --ignored --nocapture`.
Local tests cover all four stages, UTF-8 errors, absent/truncated tails,
packet UID versus request UID, startup recovery, new-process clearing, and
an earlier startup response arriving after a live update.

`fire_test_server_chart` is a separate read-only gate for MoonBot 7.73 N6 with
ChartServer access. It requests history through the public API, checks the raw
received count and UTC range against the applied summary, verifies Wide traffic,
then checks a missing-pair error while keeping the working chart populated.
Run it with `cargo test --features diagnostics --test fire_test fire_test_server_chart -- --ignored --nocapture`.
Local regressions cover ordinary/manual request separation, exact pair names,
retry source and stable tickets, reordered/duplicate chunks, wrong-method replies,
403/404/503/504 propagation, no retry after refusal, and pre-merge statistics.

Tests under `src/client/tests/` protect protocol mechanics: handshake,
reconnect, PMTU, send queues, pending Engine API routing, subscriptions, and
wire-compatible timing/retry semantics. They may instantiate internal `Client` or
`EventDispatcher` directly because their job is to lock down wire-compatible
behavior and recovery, not to demonstrate the public API.
Regression coverage includes encrypted startup profit delivery before Init,
manual strategy replacement (including empty lists, folders, pending edits and
outgoing caches), atomic rejection of invalid responses, superseded requests,
session changes, timeouts and reordered/duplicate encrypted snapshot fragments,
replays before/after Init, zero-valued live updates, candle refusal/retry timing
with partial and duplicate chunks, cancellation, and missing versus zero RTT.
Startup recovery additionally covers complete loss of the ordinary initial
states, a lost snapshot and a fresh request UID, late/duplicate replies, live
updates before/after recovery, rejection of every truncated snapshot prefix,
and older cores without the capability. FireTest requires the new core startup
step to complete before Ready and checks the first retained runtime, license,
profit and strategy-running states. The test core must therefore be updated.
Receive regressions also cover retained buffer addresses through transport/AES
and delivery, reuse of a parsed response across pending/state consumers, malformed
compressed responses retaining their waiter, grouped reordering/replays/truncated
tails, and index remapping with old snapshots and newly listed markets.
Sliced receive tests feed timestamped fragments through the runtime router,
capture its real UDP ACKs and apply them through the sender's ACK handler.
They cover ordered/reversed plain and encrypted transfers lasting over two
minutes, lost final ACKs, completion-ring aliases, idle expiry driven by other
traffic, invalid/duplicate blocks, session reset and clock rollback. Expiry of
an incomplete assembly must never produce a full ACK or partial delivery.
Market-search regressions cover exact/prefix/substring ranking, first-match ties
across aliases and canonical names, all matching fields, ASCII case handling,
whitespace, missing inputs and stable-handle identity. Reproducible receive and
single-market lookup benchmarks are documented in [performance](../docs/performance.md).

Dispatch follow-up regressions cover visual-header truncation and invalid UTF-8,
future-version/world gates, unchanged held order snapshots, equal/replaced history
scopes and MM intent changes, first-row time conversion across skipped/empty
sections, complete retained MM/liquidation rows, and single snapshot publication
before ordered event delivery. The `followup_` benchmarks measure CPU/allocations
for these paths, including retained-history and unchanged event-queue controls.

The startup-recovery build passed 1,240 unit tests and the full live FireTest on
2026-10-30 in 258.34 seconds, including the Windows settings-archive gate:
initial states before Ready, manual statistics, 10%/50% packet-loss recovery,
order lifecycle, strategy synchronization, settings restore, forced disconnect
and automatic reconnect. The added startup exchange took 310 and 405 ms for
the two primary clients in this run; these observations are not latency bounds.
The previous public library (`c416db6`) also passed quick FireTest against the
updated core (11.26 seconds). The new library reached Ready against the older
core without sending the unsupported startup request.
Ten additional connections with configured 50% loss all reached Ready with the
required initial states; measured receive loss was 49.463% (113.79 seconds).

The motivating investigation reproduced missing initial states in 3 of 10
connections with configured 50% loss for the first six seconds: all three
ordinary delivery attempts were dropped, and Ready did not recover the missing
states. That trace establishes the old delivery limitation, not the cause of
an earlier untraced failure. Temporary packet probes were removed. Deterministic
tests now require recovery even when all ordinary initial pushes are absent.

The same investigation corrected biased packet-loss sampling. A fixed-seed
regression checks one million samples at each of 0%, 5%, 10%, 25%, 50% and 100%.
It fails against the old byte-modulo sampler and passes with unbiased sampling.
Historical runs with configured 10%/50% used actual probabilities of 11.71875%
and 58.59375%. The current full run uses the corrected sampler. Functional
FireTest results are separate from the synthetic CPU measurements.

Tests under `src/events/tests.rs` and `src/state/**/tests.rs` protect Active Lib
state application and retained read models. Direct state/dispatcher use here is
intentional: these tests prove exact parser/apply behavior without needing a live
server.

## Platform Polling Test

`udp_polling.rs` verifies the OS UDP readiness contract used by the runtime
loop. It is separate from live MoonProto tests because the failure mode is in
socket polling/rearming, not in server behavior.

## Running

Fast deterministic checks:

```powershell
cargo test --lib
cargo test --test udp_polling
cargo check --examples
```

Live smoke:

```powershell
cargo test --test integration_smoke -- --ignored --nocapture
```

FireTest:

```powershell
$env:MOONPROTO_FIRETEST_PROFILE = "quick"
cargo test --release --features diagnostics,trade-feed --test fire_test fire_test_active_library_health -- --exact --ignored --nocapture
```

Set `MOONPROTO_FIRETEST_PROFILE = "full"` for the full health scenario. Keep the
exact name filter: without it, Cargo also runs the separate ignored tests below;
the quick-profile setting does not make those tests read-only.

### Remote backtest check

The full profile requires a core with a working [backtest calculator](../docs/engine_api.md#backtests-on-the-core).
The focused check uses a four-trade recording and a virtual balance of 1,000.
It reconnects, reuses the recording with two different entry thresholds, checks
the deal and chart events, and cancels a running calculation. It does not change
live strategies, trading mode or orders. Run it on an idle test calculator because
new runs replace its previous history and results.

```powershell
cargo test --release --features diagnostics --test fire_test backtest::fire_test_backtest -- --exact --ignored --nocapture
```

### Other focused checks

With `trade-feed` enabled the full profile also checks live recording on
the configured market, with background analytics and before, during and
after an open chart. Run this check alone without trading or changing settings.

```powershell
cargo test --release --features diagnostics,trade-feed --test fire_test trade_feed::fire_test_trade_feed -- --exact --ignored --nocapture
```

Both profiles print `disk busy` (device I/O activity) and `root used` (space
used on `/`, as in `df /`) in the core health summary. An unavailable reading
appears as `n/a`. A measured zero appears as `0%`. The general health check
does not wait for a disk sample.

Run the read-only heat map check to compare a plain chart with two requests
for completed Hyperliquid groups. The test reports availability and verifies
the retained order and taker positions when the core supplies the map.

```powershell
cargo test --release --features diagnostics --test fire_test fire_test_chart_heatmap -- --exact --ignored --nocapture
```

To require both readings on a Linux core with [disk telemetry](../docs/events.md),
run this read-only check. It allows 25 seconds after connection for the first
complete sample and checks that the event and retained snapshot agree.

```powershell
cargo test --release --features diagnostics --test fire_test core_management::fire_test_linux_disk -- --exact --ignored --nocapture
```

`fire_test_extreme_memory_mode` targets a Linux systemd core running N7+. It
resubmits the mode reported by Ping, checks the addressed receipt and both
clients' retained mode, and requests no mode change or restart. Local tests
cover ON/OFF encoding, encrypted delivery, core errors, and timeout handling
without predicting the running mode or resubmitting the command.

The private config selects the order backend with `order_mode = emulator` or
`order_mode = exchange` (legacy default). Emulator mode keeps the core's emulator
switch enabled throughout the full profile and restores its original value even
when a test assertion fails. The SOL gate verifies both ordinary cancellation and
N2 forced cancellation against virtual orders. BUY/pending cancellation targets
the test-created UIDs and still verifies that the test's SELL exit survives.
It does not exercise core-wide or exchange-wide cancellation: those commands can
affect pre-existing real orders and have no emulator-only scope. All other full
profile gates still run, including order fills/sells, report replication, session
resets, strategy synchronization, loss/reconnect recovery, N2 settings and Streamer.

The order-line check covers a simple BUY cancellation and a confirmed BUY
move followed by cancellation. After each case a fresh client requests one
market and all markets. It verifies the retained main segment, native/protocol
IDs, known prices and identical geometry in both responses; the moved case also
requires the actual confirmed price-move figure. Local tests cover main-thread
ownership, immutable pages, reordered/duplicate/missing pages, both snapshot
formats, temporary points, empty results and imported figures sharing an ID.

`core_management::fire_test_linux_update_status` checks addressed saved VPS
status on two fresh Linux connections, including a request queued before Ready.
It only sends GetState; it does not start or cancel Ubuntu maintenance.

On 2026-11-29, the full emulator profile passed against Linux MoonBot 7.73 N5
in 247.58 seconds. It received the full snapshot of 911 markets / 386,500 candles
under 10% packet loss, applied BTC/ETH/SOL chart archives, and fetched both
late-client order-line scenarios for one and all markets. FireTest verifies
outgoing Wide DATA for all three request types and incoming Wide DATA while
packet-loss diagnostics are enabled. The candle request is automatic at
subscription time, so its counters cover the client's complete lifetime.
The run also passed 50% loss/reconnect recovery, report replication, emulator
order fills/cancellations/moves, session profits, strategy/folder synchronization,
settings and Moon Streamer restoration. The original emulator mode was restored.

The upgrade path was also checked through the real MoonTerminal UI: a cold client
using this SDK connected to N4, sent the named N5 update, and automatically
reconnected after the core installed and restarted. The recorded transition took
34.313 seconds. The terminal displayed N5/Ready and rendered both earlier candles
and the detailed SOL chart archive through Wide after reconnecting.

Wide regressions cover request-specific fragment progress, late reply binding,
duplicates, unrelated traffic, local parsing/application delays, session-bound
MACs for all five frame types, separate encrypted replay windows, small V2
requests, pre-authorization queues, MTU reduction and buffer release.

For an independent Delphi peer, compile `tests/wide_peer.dpr` with the MoonBot
`MoonProto` directory on the unit search path. Set `MOONPROTO_DELPHI_WIDE_PEER`
to the resulting executable and run:

```text
cargo test --lib rust_delphi_slow_loss -- --ignored --nocapture
```

The native peer uses the actual Delphi Wide classes. The test exchanges packed
frames over process pipes with controlled timestamps and loss; it is separate
from the live UDP FireTest. Three rounds transfer 3,710,013 bytes in both
directions with exact byte comparison, late reply binding, loss, duplicates,
explicit MTU reduction and a silent large-packet blackhole. Model completion
times are 68, 74 and 70 seconds. Each round releases both payload buffers.
Three further rounds drop all acknowledgements and require idle cleanup on
both sides. Delphi live heap after cleanup is checked across repeated rounds.

Focused strategy checks on an updated test core (`allow_mutation = true`):

```powershell
cargo test --release --features diagnostics --test fire_test fire_test_strategy_folder_sync -- --exact --ignored --nocapture
cargo test --release --features diagnostics --test fire_test fire_test_strategy_order_sync -- --exact --ignored --nocapture
```

These create their own strategy/folder fixtures, check two-way delivery plus cold
and reconnected clients, and remove their fixtures. Folder sync covers empty and
nested folders, combined rename/path edits, and deletion. Order sync covers
reorders with and without parameter edits.

Focused N2 controls on an updated core (`allow_mutation = true`):

```powershell
cargo test --release --features diagnostics --test fire_test n2_controls::fire_test_n2_controls -- --exact --ignored --nocapture
cargo test --release --features diagnostics --test fire_test fire_test_moon_streamer_controls -- --exact --ignored --nocapture
```

The N2 controls case toggles `cancel_buys_on_exit` through compact and full
settings, checks both clients, and imports a legacy full snapshot while the
policy is enabled to verify that omission does not disable it. It restores the
original policy even if a mutation assertion fails. It does not shut down the
core or send order commands. The full profile also includes this settings gate.
The focused case reuses the existing 50% packet-loss gate: read-only Engine
requests, live trades/orderbook delivery, an outgoing network blackhole and
automatic reconnect. It then requires fresh chart-text events without
reselecting the chart.
This proves recovery on the observed reconnect path; hard-session token changes
and rebuilt runtime owners also have deterministic regressions.

The separate Moon Streamer case changes and restores source/reception/distribution,
checks cross-client broadcasts and a new connection, and reads diagnostics and
subscribers. Both focused cases verify unchanged emulator and strategy runtime
state. They complement the quick health profile; they do not run the full
profile's order, session-reset and strategy-mutation scenarios.

`fire_test_core_problems` checks diagnostic-list delivery and test notifications;
see [its opt-in clear behavior](../docs/problems.md#firetest) before running it.

`fire_test_telegram_state` is read-only: initial Telegram state, passive refresh
and a second connection. It never starts login, changes proxy or logs out;
see [Telegram](../docs/telegram.md#firetest).

Focused report replication and archived-trace check (`allow_mutation = true`):

```powershell
cargo test --release --features diagnostics --test fire_test fire_test_report_database_replication -- --exact --ignored --nocapture
```

This creates an emulator trade, moves its BUY and SELL, closes it, and waits for
the closed report row before requesting traces. It checks line types, point
counts, UTC times, prices and segment geometry; repeated requests and an absent
archive must complete with the correct tickets. A client connected after the
trade closed must fetch exactly the same archive using its persisted ReportUID.
It also requires the core's report chart fields: entry creation time must precede
entry completion, corridor prices must be finite and nonnegative, and the offline
SQLite replica must preserve all three values exactly. A plain order may have
zero corridor prices; nonzero prices and reversed DOWN/UP values are covered by
the deterministic report tests.
The gate also checks offline report catch-up and delete/restore, restores the
emulator setting and deleted flag, and leaves the test trade in the report.
It is included in the full FireTest profile as well.

Live retained-memory warmup check (Windows only):

```powershell
cargo test --release --features diagnostics --test fire_test fire_test_retained_memory_warmup -- --ignored --nocapture --test-threads=1
```

This check trims the FireTest process working set, then verifies through the
public `MoonClient` path that its owned history worker restores a materialized
retained ring. It does not mutate the MoonBot server.

Live trades versus the raw chart archive (read-only, about 140 seconds):

```powershell
cargo test --release --features diagnostics --test fire_test history_compare::fire_test_live_trades_vs_raw_archive -- --exact --ignored --nocapture
```

This collects live rows for three markets before requesting any archive, lets
late packets settle, and captures each decoded archive before the history merge.
It writes live/archive/merged CSVs and five-second volume buckets under
`target/history-compare-<timestamp>`. Output includes exact multiset overlap,
BUY/SELL volume totals and physical UDP payload byte counts after Ready.
Different aggregation can change row counts without losing volume. The gate
requires <=3% total-volume difference between independent live/archive data and
between merged/live data through the join; the settled archive-owned region
must match exactly. Repeated requests and a late-packet wait must leave that
region unchanged. This is not a guarantee of zero packet loss.

Quick FireTest is the frequent development gate. Full FireTest is the
destructive/stress gate for “this is a good point” decisions.

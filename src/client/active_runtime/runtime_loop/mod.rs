//! Runtime-owner loop and command handlers for `MoonClient`.
//!
//! The loop driver lives here; its two halves are split out:
//!   - `handlers` — draining the command channel and dispatching each
//!     [`RuntimeCommand`], plus scheduling the async Engine API requests.
//!   - `pending`  — the in-flight request state and the per-tick `poll_*`
//!     helpers that drain it.

use super::commands::{
    GuardedOrderAction, RuntimeCommand, RuntimeCommandKind, RuntimeTradeCommandKind, StratRuntimeCommand,
    UiRuntimeCommand,
};
use super::*;
use crate::client::init::{RuntimeInitMachine, RuntimeInitPoll, RuntimeInitStatus};
use parking_lot::RwLock;
use std::collections::VecDeque;

mod handlers;
mod pending;

use handlers::*;
use pending::*;

/// Returns true when a new market requires a fresh protocol/domain owner.
pub(super) fn runtime_loop(
    mut client: Client,
    mut dispatcher: crate::events::EventDispatcher,
    rx: &RuntimeReceiver,
    event_sink: MoonEventSink,
    snapshot: Arc<RwLock<Option<MoonClientSnapshot>>>,
    startup_status: Arc<RwLock<StartupStatus>>,
    connect: ConnectConfig,
    ready_tx: Option<mpsc::Sender<Result<(), ConnectError>>>,
    deferred_commands: &mut VecDeque<RuntimeCommand>,
    market_reinit: bool,
) -> bool {
    client.transport.runtime = Some(Arc::clone(&rx.control));
    let api_pending = Arc::clone(&client.pending_api.api_pending);
    let mut pending = RuntimePending::default();
    let mut startup = Some(RuntimeInitMachine::new(connect, &mut dispatcher));
    let startup_started_at = Instant::now();
    let mut dispatch_buffers = InlineDispatchBuffers::default();
    let mut settings_refresh = SettingsRefresh::default();
    let mut startup_publisher = StartupStatusPublisher::new(startup_status);
    startup_publisher.publish(
        &client,
        startup.as_ref().map(RuntimeInitMachine::startup_status),
        true,
    );
    #[cfg(any(test, feature = "diagnostics"))]
    let profile_metrics = Arc::clone(&client.metrics.protocol_metrics);
    loop {
        #[cfg(any(test, feature = "diagnostics"))]
        let turn_profile = crate::client::thread_cpu::ProfileTimer::start();
        #[cfg(any(test, feature = "diagnostics"))]
        let command_drain_start = crate::client::thread_cpu::ProfileTimer::start();
        let (stop, changed) = if startup.is_some() || !client.domain_ready_for_typed_send() {
            let result = drain_commands_during_startup(rx, deferred_commands);
            if client.is_authorized() {
                deferred_commands.retain(|cmd| {
                    if let RuntimeCommand::Ui(UiRuntimeCommand::LinuxUpdate { uid, action, revision }) = cmd {
                        client.ui_linux_update(*uid, *action, *revision);
                        return false;
                    }
                    if let RuntimeCommand::Ui(UiRuntimeCommand::CoreRestart { uid }) = cmd {
                        client.send_typed_domain_cmd(crate::commands::ui::build_core_restart(*uid), Command::UI);
                        return false;
                    }
                    true
                });
            }
            result
        } else {
            drain_deferred_and_live_commands(
                &mut client,
                &mut dispatcher,
                rx,
                &mut pending,
                deferred_commands,
            )
        };
        #[cfg(any(test, feature = "diagnostics"))]
        client
            .metrics
            .protocol_metrics
            .record_profile_phase_labeled(
                ProfilePhase::RuntimeCommandDrain,
                command_drain_start.elapsed(),
                u8::MAX,
                u8::MAX,
                0,
            );
        if changed {
            publish_snapshot_profiled(&client, &dispatcher, &snapshot);
        }
        if stop {
            break;
        }

        let before = dispatcher.queued_event_count();
        if !run_protocol_step(&mut client, &mut dispatcher, &mut dispatch_buffers) {
            break;
        }
        if !client.domain_ready_for_typed_send() {
            dispatcher.orders.interrupt_stop_losses();
            dispatcher.strategy_history.interrupt();
            dispatcher.report_charts.interrupt();
        }

        #[cfg(any(test, feature = "diagnostics"))]
        let tail_profile = crate::client::thread_cpu::ProfileTimer::start();
        let state_changed = if let Some(startup_machine) = startup.as_mut() {
            #[cfg(any(test, feature = "diagnostics"))]
            let init_poll_start = crate::client::thread_cpu::ProfileTimer::start();
            #[cfg(any(test, feature = "diagnostics"))]
            let (init_cmd, init_api_method) = startup_machine.profile_source();
            let init_poll = startup_machine.poll(&mut client, &mut dispatcher);
            #[cfg(any(test, feature = "diagnostics"))]
            client
                .metrics
                .protocol_metrics
                .record_profile_phase_labeled(
                    ProfilePhase::InitStep,
                    init_poll_start.elapsed(),
                    init_cmd,
                    init_api_method,
                    0,
                );
            // VPS recovery is independent of exchange login; the normal snapshot still waits for Ready.
            for event in dispatcher.startup_linux_events(before) {
                event_sink.emit_domain(event);
            }
            match init_poll {
                RuntimeInitPoll::Pending { changed } => changed,
                RuntimeInitPoll::Ready(_result) => {
                    if market_reinit {
                        rx.discard_previous_market();
                        for command in deferred_commands.drain(..) { reject_obsolete_command(command); }
                    }
                    // History sizing depends on the connected exchange, so
                    // publish session identity before creating the auto worker.
                    dispatcher.set_session_identity(
                        client.server_info().clone(),
                        client.auth_info().cloned(),
                    );
                    if client.trade_storage_intent().is_some() {
                        sync_runtime_trade_storage_scope(&client, &mut dispatcher);
                        schedule_auto_candles_snapshot(&mut client, &mut pending);
                    }
                    publish_snapshot_profiled(&client, &dispatcher, &snapshot);
                    client.fire_lifecycle(LifecycleEvent::InitStepCompleted {
                        step: "StartupSnapshot",
                        elapsed_ms: startup_started_at.elapsed().as_millis() as u64,
                    });
                    publish_queued_events(&mut dispatcher, &event_sink);
                    client.fire_lifecycle(LifecycleEvent::InitStepCompleted {
                        step: "StartupEvents",
                        elapsed_ms: startup_started_at.elapsed().as_millis() as u64,
                    });
                    startup_publisher.mark_ready(&client, startup_machine.startup_status());
                    client.fire_lifecycle(LifecycleEvent::Ready);
                    if let Some(tx) = ready_tx.as_ref() {
                        let _ = tx.send(Ok(()));
                    }
                    startup = None;
                    true
                }
                RuntimeInitPoll::Failed(err) => {
                    startup_publisher.mark_failed(&client, startup_machine.startup_status());
                    client.fire_lifecycle(LifecycleEvent::ConnectFailed { error: err.clone() });
                    if let Some(tx) = ready_tx.as_ref() {
                        let _ = tx.send(Err(err));
                    }
                    break;
                }
            }
        } else {
            #[cfg(any(test, feature = "diagnostics"))]
            let pending_start = crate::client::thread_cpu::ProfileTimer::start();
            let server_info_changed = poll_server_info(&mut client, &mut pending, &mut dispatcher);
            if let Some(previous) = pending.previous_market.take() {
                dispatcher.orders.interrupt_stop_losses();
                dispatcher.strategy_history.interrupt();
                // Publish an empty new market with the next revision. Clearing the slot
                // would restart its public monotonic revision at one after initialization.
                dispatcher = crate::events::EventDispatcher::new();
                dispatcher.set_session_identity(client.server_info().clone(), None);
                publish_snapshot_profiled(&client, &dispatcher, &snapshot);
                startup_publisher.shared.write().state = StartupState::Reconnecting;
                client.fire_lifecycle(LifecycleEvent::MarketChanged {
                    previous: Arc::new(previous), current: Arc::new(client.server_info().clone()),
                });
                return true;
            }
            #[cfg(any(test, feature = "diagnostics"))]
            let auto_candles_start = crate::client::thread_cpu::ProfileTimer::start();
            let candles_changed = poll_auto_candles(&mut client, &mut pending, &mut dispatcher);
            #[cfg(any(test, feature = "diagnostics"))]
            client
                .metrics
                .protocol_metrics
                .record_profile_phase_labeled(
                    ProfilePhase::PendingAutoCandles,
                    auto_candles_start.elapsed(),
                    u8::MAX,
                    u8::MAX,
                    pending.auto_candles.len() + pending.auto_candles_apply.len(),
                );
            if !pending.auto_candles_requested && pending.auto_candles_scope.is_some() {
                request_auto_candles_if_due(&mut client, &mut pending);
            }
            let market_history_changed =
                poll_market_history(&mut client, &mut pending, &mut dispatcher);
            #[cfg(any(test, feature = "diagnostics"))]
            let coin_card_start = crate::client::thread_cpu::ProfileTimer::start();
            let coin_card_changed = poll_coin_card_candles(
                &mut pending.coin_card_candles,
                &mut dispatcher,
                &api_pending,
            );
            #[cfg(any(test, feature = "diagnostics"))]
            client
                .metrics
                .protocol_metrics
                .record_profile_phase_labeled(
                    ProfilePhase::PendingCoinCard,
                    coin_card_start.elapsed(),
                    u8::MAX,
                    u8::MAX,
                    pending.coin_card_candles.len(),
                );
            #[cfg(any(test, feature = "diagnostics"))]
            let transfer_assets_start = crate::client::thread_cpu::ProfileTimer::start();
            let transfer_assets_changed =
                poll_transfer_assets(&mut pending, &mut dispatcher, &api_pending);
            #[cfg(any(test, feature = "diagnostics"))]
            client
                .metrics
                .protocol_metrics
                .record_profile_phase_labeled(
                    ProfilePhase::PendingTransferAssets,
                    transfer_assets_start.elapsed(),
                    u8::MAX,
                    u8::MAX,
                    pending.transfer_assets.len() + pending.transfer_assets_batches.len(),
                );
            #[cfg(any(test, feature = "diagnostics"))]
            let account_start = crate::client::thread_cpu::ProfileTimer::start();
            let account_changed = poll_account_refreshes(
                &mut pending.account_refreshes,
                &mut dispatcher,
                &api_pending,
            );
            #[cfg(any(test, feature = "diagnostics"))]
            client
                .metrics
                .protocol_metrics
                .record_profile_phase_labeled(
                    ProfilePhase::PendingAccount,
                    account_start.elapsed(),
                    u8::MAX,
                    u8::MAX,
                    pending.account_refreshes.len(),
                );
            #[cfg(any(test, feature = "diagnostics"))]
            let engine_actions_start = crate::client::thread_cpu::ProfileTimer::start();
            poll_engine_actions(&mut pending.engine_actions, &mut dispatcher, &api_pending, client.peer_app_token);
            #[cfg(any(test, feature = "diagnostics"))]
            client
                .metrics
                .protocol_metrics
                .record_profile_phase_labeled(
                    ProfilePhase::PendingEngineActions,
                    engine_actions_start.elapsed(),
                    u8::MAX,
                    u8::MAX,
                    pending.engine_actions.len(),
                );
            #[cfg(any(test, feature = "diagnostics"))]
            client
                .metrics
                .protocol_metrics
                .record_profile_phase_labeled(
                    ProfilePhase::RuntimePending,
                    pending_start.elapsed(),
                    u8::MAX,
                    u8::MAX,
                    pending.auto_candles.len()
                        + pending.auto_candles_apply.len()
                        + pending.market_history.len()
                        + pending.market_history_apply.len()
                        + pending.coin_card_candles.len()
                        + pending.account_refreshes.len()
                        + pending.transfer_assets.len()
                        + pending.engine_actions.len(),
                );
            let now = Instant::now();
            let strategy_edits_changed = dispatcher.tick_strategy_edit_timeouts(now);
            dispatcher.tick_trace_timeouts(now);
            server_info_changed
                || candles_changed
                || market_history_changed
                || coin_card_changed
                || transfer_assets_changed
                || account_changed
                || strategy_edits_changed
        };
        startup_publisher.publish(
            &client,
            startup.as_ref().map(RuntimeInitMachine::startup_status),
            false,
        );
        if startup.is_none() {
            settings_refresh.poll(&client, &dispatcher);
            dispatcher.poll_settings_snapshot(&client);
        }
        #[cfg(any(test, feature = "diagnostics"))]
        let events_profile = crate::client::thread_cpu::ProfileTimer::start();
        if startup.is_none() {
            let events =
                take_queued_events_and_publish_snapshot(&client, &mut dispatcher, &snapshot, state_changed);
            // Snapshot was published before events were emitted, while the
            // runtime still held the state that produced those events. Event
            // delivery itself runs after state apply and snapshot publish, not
            // inline inside user callbacks.
            emit_domain_events(events, &event_sink);
        }

        #[cfg(any(test, feature = "diagnostics"))]
        profile_metrics.record_profile_phase_labeled(
            ProfilePhase::RuntimeEvents, events_profile.elapsed(), u8::MAX, u8::MAX, 0,
        );
        #[cfg(any(test, feature = "diagnostics"))]
        let command_drain_start = crate::client::thread_cpu::ProfileTimer::start();
        let (stop, changed) = if startup.is_some() || !client.domain_ready_for_typed_send() {
            drain_commands_during_startup(rx, deferred_commands)
        } else {
            drain_deferred_and_live_commands(
                &mut client,
                &mut dispatcher,
                rx,
                &mut pending,
                deferred_commands,
            )
        };
        #[cfg(any(test, feature = "diagnostics"))]
        client
            .metrics
            .protocol_metrics
            .record_profile_phase_labeled(
                ProfilePhase::RuntimeCommandDrain,
                command_drain_start.elapsed(),
                u8::MAX,
                u8::MAX,
                0,
            );
        if changed {
            publish_snapshot_profiled(&client, &dispatcher, &snapshot);
        }
        if stop {
            break;
        }
        #[cfg(any(test, feature = "diagnostics"))]
        profile_metrics.record_profile_phase_labeled(
            ProfilePhase::RuntimeTail, tail_profile.elapsed(), u8::MAX, u8::MAX, 0,
        );
        #[cfg(any(test, feature = "diagnostics"))]
        profile_metrics.record_profile_phase_labeled(
            ProfilePhase::RuntimeTurn, turn_profile.elapsed(), u8::MAX, u8::MAX, 0,
        );
    }
    dispatcher.orders.interrupt_stop_losses();
    if client.shutdown_requested() {
        startup_publisher.mark_disconnected();
    }
    false
}

const STARTUP_STATUS_PUBLISH_INTERVAL: Duration = Duration::from_millis(250);
const STARTUP_RATE_SAMPLE_INTERVAL: Duration = Duration::from_millis(500);

struct StartupStatusPublisher {
    shared: Arc<RwLock<StartupStatus>>,
    cached: StartupStatus,
    elapsed_offset_ms: u64,
    started_at: Instant,
    bytes_offset: u64,
    blocks_offset: u64,
    duplicates_offset: u64,
    last_publish_at: Instant,
    last_rate_sample_at: Instant,
    last_rate_bytes: u64,
    last_authorized: bool,
    ever_authorized: bool,
    startup_finished: bool,
}

impl StartupStatusPublisher {
    fn new(shared: Arc<RwLock<StartupStatus>>) -> Self {
        let cached = *shared.read();
        let now = Instant::now();
        Self {
            shared,
            cached,
            elapsed_offset_ms: cached.elapsed_ms,
            started_at: now,
            bytes_offset: cached.received_sliced_bytes,
            blocks_offset: cached.received_sliced_blocks,
            duplicates_offset: cached.duplicate_sliced_blocks,
            last_publish_at: now
                .checked_sub(STARTUP_STATUS_PUBLISH_INTERVAL)
                .unwrap_or(now),
            last_rate_sample_at: now,
            last_rate_bytes: cached.received_sliced_bytes,
            last_authorized: false,
            ever_authorized: matches!(
                cached.state,
                StartupState::Initializing | StartupState::Ready | StartupState::Reconnecting
            ),
            startup_finished: cached.state == StartupState::Ready,
        }
    }

    fn publish(&mut self, client: &Client, init: Option<RuntimeInitStatus>, force: bool) {
        let authorized = client.is_authorized();
        if self.last_authorized && !authorized {
            self.cached.reconnect_count = self.cached.reconnect_count.saturating_add(1);
        }
        self.last_authorized = authorized;
        self.ever_authorized |= authorized;

        let state = if self.startup_finished {
            if authorized && client.domain_ready_for_typed_send() {
                StartupState::Ready
            } else {
                StartupState::Reconnecting
            }
        } else if authorized {
            StartupState::Initializing
        } else if self.ever_authorized || self.cached.reconnect_count > 0 {
            StartupState::Reconnecting
        } else {
            StartupState::Connecting
        };

        let now = Instant::now();
        let init_changed = init.is_some_and(|value| {
            self.cached.current_step != value.current_step
                || self.cached.completed_steps != value.completed_steps
                || self.cached.current_step_retries != value.current_step_retries
                || self.cached.total_init_retries != value.total_retries
        });
        let state_changed = self.cached.state != state;
        if !force
            && !init_changed
            && !state_changed
            && now.duration_since(self.last_publish_at) < STARTUP_STATUS_PUBLISH_INTERVAL
        {
            return;
        }

        self.cached.state = state;
        self.cached.current_local_udp_port = client.transport.current_local_port;
        self.cached.current_port_sent_packets = client.transport.current_sent_packets;
        self.cached.current_port_received_packets = client.transport.current_received_packets;
        self.cached.current_port_sent_bytes = client.transport.current_sent_bytes;
        self.cached.current_port_received_bytes = client.transport.current_received_bytes;
        self.cached.previous_local_udp_port = client.transport.previous_local_port;
        self.cached.sent_packets_before_last_port_change = client.transport.previous_sent_packets;
        self.cached.received_packets_before_last_port_change =
            client.transport.previous_received_packets;
        self.cached.local_port_change_count = client.transport.rebind_count;
        self.cached.sent_bytes_before_last_port_change = client.transport.previous_sent_bytes;
        self.cached.received_bytes_before_last_port_change = client.transport.previous_received_bytes;
        if self.startup_finished {
            self.store(now);
            return;
        }

        if let Some(init) = init {
            self.cached.current_step = init.current_step;
            self.cached.completed_steps = init.completed_steps;
            self.cached.current_step_retries = init.current_step_retries;
            self.cached.total_init_retries = init.total_retries;
        }

        let progress = client.transport.recv_slicer.progress_snapshot();
        self.cached.elapsed_ms = self
            .elapsed_offset_ms
            .saturating_add(self.started_at.elapsed().as_millis() as u64);
        self.cached.received_sliced_bytes = self
            .bytes_offset
            .saturating_add(progress.unique_payload_bytes);
        self.cached.received_sliced_blocks =
            self.blocks_offset.saturating_add(progress.unique_blocks);
        self.cached.duplicate_sliced_blocks = self
            .duplicates_offset
            .saturating_add(progress.duplicate_blocks);
        self.cached.active_sliced_transfers =
            u16::try_from(progress.active_transfers).unwrap_or(u16::MAX);
        self.cached.active_received_blocks =
            u32::try_from(progress.active_received_blocks).unwrap_or(u32::MAX);
        self.cached.active_expected_blocks =
            u32::try_from(progress.active_expected_blocks).unwrap_or(u32::MAX);
        self.cached.idle_for_ms = progress.last_progress_ms.map(|last| {
            u64::try_from(client.now_ms().saturating_sub(last).max(0)).unwrap_or(u64::MAX)
        });

        let rate_interval = now.duration_since(self.last_rate_sample_at);
        if rate_interval >= STARTUP_RATE_SAMPLE_INTERVAL {
            let bytes = self.cached.received_sliced_bytes;
            let elapsed_ms = rate_interval.as_millis().max(1) as u64;
            self.cached.receive_rate_bytes_per_sec = bytes
                .saturating_sub(self.last_rate_bytes)
                .saturating_mul(1000)
                / elapsed_ms;
            self.last_rate_bytes = bytes;
            self.last_rate_sample_at = now;
        }

        if client.ping_count > 0 {
            self.cached.round_trip_ms = u32::try_from(client.round_trip_delay).ok();
            self.cached.path_mtu_bytes = Some(client.actual_pmtu);
            self.cached.downlink_delivery_percent =
                Some((client.rs * 100.0).round().clamp(0.0, 100.0) as u8);
        }
        self.store(now);
    }

    fn mark_ready(&mut self, client: &Client, init: RuntimeInitStatus) {
        self.publish(client, Some(init), true);
        self.cached
            .completed_steps
            .insert(InitStep::StartupSnapshot);
        self.cached.completed_steps.insert(InitStep::StartupEvents);
        self.cached.current_step = None;
        self.cached.current_step_retries = 0;
        self.cached.state = StartupState::Ready;
        self.startup_finished = true;
        self.store(Instant::now());
    }

    fn mark_failed(&mut self, client: &Client, init: RuntimeInitStatus) {
        self.publish(client, Some(init), true);
        self.cached.state = StartupState::Failed;
        self.store(Instant::now());
    }

    fn mark_disconnected(&mut self) {
        self.cached.state = StartupState::Disconnected;
        self.store(Instant::now());
    }

    fn store(&mut self, now: Instant) {
        *self.shared.write() = self.cached;
        self.last_publish_at = now;
    }
}

#[cfg(test)]
mod startup_status_tests {
    use super::*;
    use crate::protocol::slicing::SliceHeader;

    fn test_client() -> Client {
        Client::new(ClientConfig::new("127.0.0.1", 3000, [0; 16], [0; 16]))
    }

    fn receive_partial_sliced(client: &mut Client, datagram_num: u16) {
        let mut payload = Vec::new();
        SliceHeader {
            datagram_num,
            block_num: 0,
            max_block_num: 1,
        }
        .write_to(&mut payload);
        payload.extend_from_slice(&[Command::API.to_byte(), 0xAA]);
        client
            .transport
            .recv_slicer
            .set_last_online(client.now_ms());
        let _ = client.transport.recv_slicer.on_new_sliced(&payload);
    }

    #[test]
    fn publisher_reports_live_transfer_and_channel_state() {
        let shared = Arc::new(RwLock::new(StartupStatus::default()));
        let mut publisher = StartupStatusPublisher::new(Arc::clone(&shared));
        let mut client = test_client();
        client.authorized = true;
        client.ping_count = 1;
        client.round_trip_delay = 321;
        client.actual_pmtu = 1200;
        client.rs = 0.91;
        client.transport.current_local_port = Some(31000);
        client.transport.current_sent_packets = 17;
        client.transport.current_received_packets = 23;
        client.transport.current_sent_bytes = 170;
        client.transport.current_received_bytes = 230;
        client.transport.previous_local_port = Some(30999);
        client.transport.previous_sent_packets = 11;
        client.transport.previous_received_packets = 13;
        client.transport.previous_sent_bytes = 110;
        client.transport.previous_received_bytes = 130;
        client.transport.rebind_count = 1;
        receive_partial_sliced(&mut client, 7);
        publisher.last_rate_sample_at = Instant::now() - Duration::from_secs(1);

        publisher.publish(
            &client,
            Some(RuntimeInitStatus {
                current_step: Some(InitStep::GetMarketsList),
                ..RuntimeInitStatus::default()
            }),
            true,
        );

        let status = *shared.read();
        assert_eq!(status.state, StartupState::Initializing);
        assert_eq!(status.current_step, Some(InitStep::GetMarketsList));
        assert_eq!(status.received_sliced_bytes, 2);
        assert_eq!(status.received_sliced_blocks, 1);
        assert_eq!(status.active_sliced_transfers, 1);
        assert_eq!(status.active_received_blocks, 1);
        assert_eq!(status.active_expected_blocks, 2);
        assert!(status.receive_rate_bytes_per_sec > 0);
        assert_eq!(status.round_trip_ms, Some(321));
        assert_eq!(status.path_mtu_bytes, Some(1200));
        assert_eq!(status.downlink_delivery_percent, Some(91));
        assert_eq!(status.current_local_udp_port, Some(31000));
        assert_eq!(status.current_port_sent_packets, 17);
        assert_eq!(status.current_port_received_packets, 23);
        assert_eq!(status.previous_local_udp_port, Some(30999));
        assert_eq!(status.sent_packets_before_last_port_change, 11);
        assert_eq!(status.received_packets_before_last_port_change, 13);
        assert_eq!(status.local_port_change_count, 1);
        assert_eq!(status.current_port_sent_bytes, 170);
        assert_eq!(status.current_port_received_bytes, 230);
        assert_eq!(status.sent_bytes_before_last_port_change, 110);
        assert_eq!(status.received_bytes_before_last_port_change, 130);
    }

    #[test]
    fn reconnect_is_counted_once_and_ready_freezes_startup_transfer_totals() {
        let shared = Arc::new(RwLock::new(StartupStatus::default()));
        let mut publisher = StartupStatusPublisher::new(Arc::clone(&shared));
        let mut client = test_client();
        client.authorized = true;
        receive_partial_sliced(&mut client, 7);
        let mut init = RuntimeInitStatus::default();
        init.completed_steps.insert(InitStep::PostInitFlush);
        publisher.mark_ready(&client, init);
        client.set_domain_ready(true);
        let bytes_at_ready = shared.read().received_sliced_bytes;

        client.authorized = false;
        publisher.publish(&client, None, true);
        publisher.publish(&client, None, true);
        assert_eq!(shared.read().state, StartupState::Reconnecting);
        assert_eq!(shared.read().reconnect_count, 1);

        receive_partial_sliced(&mut client, 8);
        client.authorized = true;
        client.transport.current_sent_bytes = 111;
        client.transport.current_received_bytes = 222;
        publisher.publish(&client, None, true);
        let status = *shared.read();
        assert_eq!(status.state, StartupState::Ready);
        assert_eq!(status.reconnect_count, 1);
        assert_eq!(status.received_sliced_bytes, bytes_at_ready);
        assert_eq!(status.current_port_sent_bytes, 111);
        assert_eq!(status.current_port_received_bytes, 222);
        assert!(status.completed_steps.contains(InitStep::StartupSnapshot));
        assert!(status.completed_steps.contains(InitStep::StartupEvents));
    }

    #[test]
    fn startup_rtt_distinguishes_missing_ping_from_received_zero() {
        let shared = Arc::new(RwLock::new(StartupStatus::default()));
        let mut publisher = StartupStatusPublisher::new(Arc::clone(&shared));
        let mut client = test_client();
        publisher.publish(&client, None, true);
        assert_eq!(shared.read().round_trip_ms, None);
        for rtt in [0, 123, 0] {
            client.ping_count += 1;
            client.round_trip_delay = rtt;
            publisher.publish(&client, None, true);
            assert_eq!(shared.read().round_trip_ms, Some(rtt as u32));
        }
    }
}

const SETTINGS_RETRY_MS: i64 = 5_000;

#[derive(Default)]
struct SettingsRefresh {
    requested_server_token: u64,
    last_request_ms: i64,
}

impl SettingsRefresh {
    fn request_due(&self, server_token: u64, now_ms: i64) -> bool {
        self.requested_server_token != server_token
            || (now_ms - self.last_request_ms).abs() >= SETTINGS_RETRY_MS
    }

    fn poll(&mut self, client: &Client, dispatcher: &crate::events::EventDispatcher) {
        if !client.authorized || client.server_token == 0 {
            return;
        }
        let need_client_settings = dispatcher.settings.client_settings_server_token != client.server_token;
        let need_shared_config = dispatcher.settings.shared_config_server_token != client.server_token;
        if !need_client_settings && !need_shared_config {
            return;
        }
        let now_ms = client.now_ms();
        if self.request_due(client.server_token, now_ms) {
            if need_client_settings { client.ui_settings_request(); }
            if need_shared_config { client.ui_shared_config_request(); }
            self.requested_server_token = client.server_token;
            self.last_request_ms = now_ms;
        }
    }
}

#[derive(Default)]
struct InlineDispatchBuffers {
    event_buf: Vec<crate::events::Event>,
    payload_buf: Vec<(Command, DecodedPayload)>,
    active_actions_buf: Vec<crate::events::ActiveAction>,
}

fn run_protocol_step(
    client: &mut Client,
    dispatcher: &mut crate::events::EventDispatcher,
    buffers: &mut InlineDispatchBuffers,
) -> bool {
    let mut mode = RunMode::with_buffers(
        dispatcher,
        std::mem::take(&mut buffers.event_buf),
        std::mem::take(&mut buffers.payload_buf),
        std::mem::take(&mut buffers.active_actions_buf),
    );
    let keep_running = (ProtocolCore { client }).run_step(&mut mode);
    let (event_buf, payload_buf, active_actions_buf) = mode.into_buffers();
    buffers.event_buf = event_buf;
    buffers.payload_buf = payload_buf;
    buffers.active_actions_buf = active_actions_buf;
    keep_running
}

pub(super) fn publish_queued_events(
    dispatcher: &mut crate::events::EventDispatcher,
    event_sink: &MoonEventSink,
) -> bool {
    let events = dispatcher.take_queued_events();
    let changed = !events.is_empty();
    emit_domain_events(events, event_sink);
    changed
}

pub(super) fn take_queued_events_and_publish_snapshot(
    client: &Client,
    dispatcher: &mut crate::events::EventDispatcher,
    snapshot: &RwLock<Option<MoonClientSnapshot>>,
    state_changed: bool,
) -> Vec<crate::events::Event> {
    // A soft rebind can keep both the server token and the authorized bit.
    if !client.authorized || client.auth_status != AuthStatus::AuthDone || client.waiting_hello
        || !client.domain_ready_for_typed_send()
    {
        dispatcher.invalidate_balance_confirmation();
    }
    let balance_changed = std::mem::take(&mut dispatcher.balance_status_changed);
    let events = dispatcher.take_queued_events();
    if state_changed || balance_changed || !events.is_empty() {
        publish_snapshot_profiled(client, dispatcher, snapshot);
    }
    events
}

pub(super) fn emit_domain_events(events: Vec<crate::events::Event>, event_sink: &MoonEventSink) {
    for event in events {
        event_sink.emit_domain(event);
    }
}

pub(super) fn publish_snapshot(
    dispatcher: &crate::events::EventDispatcher,
    snapshot: &RwLock<Option<MoonClientSnapshot>>,
) {
    let next = Arc::new(dispatcher.snapshot());
    let mut guard = snapshot.write();
    let revision = guard
        .as_ref()
        .map(|snapshot| snapshot.revision().saturating_add(1))
        .unwrap_or(1);
    *guard = Some(MoonClientSnapshot::new(revision, next));
}

fn publish_snapshot_profiled(
    client: &Client,
    dispatcher: &crate::events::EventDispatcher,
    snapshot: &RwLock<Option<MoonClientSnapshot>>,
) {
    #[cfg(not(any(test, feature = "diagnostics")))]
    let _ = client;
    #[cfg(any(test, feature = "diagnostics"))]
    let snapshot_start = crate::client::thread_cpu::ProfileTimer::start();
    publish_snapshot(dispatcher, snapshot);
    #[cfg(any(test, feature = "diagnostics"))]
    client
        .metrics
        .protocol_metrics
        .record_profile_phase_labeled(
            ProfilePhase::SnapshotPublish,
            snapshot_start.elapsed(),
            u8::MAX,
            u8::MAX,
            0,
        );
}

#[cfg(test)]
mod optimization_bench;
#[cfg(test)]
mod strategy_refresh_tests;
#[cfg(test)]
mod moon_streamer_tests;
#[cfg(test)]
mod extreme_memory_tests;
#[cfg(test)]
mod settings_refresh_tests;

#[cfg(test)]
mod tests {
    mod guarded_orders;
    mod selected_orders;
    mod force_cancel;
    mod idle_wait;
    mod history_and_stops;
    mod report_chart;
    mod backtest;
    mod market_switch;
    mod identity_refresh;
    use super::*;
    use crate::commands::engine_api::ServerInfo;
    use crate::commands::market::{BaseCurrency, ExchangeCode};
    use crate::commands::strategy_serializer::{FieldValue, StrategyFields, StrategySnapshot};
    use crate::commands::trade::{
        BaseCommandHeader, CanonicalOrderState, DelphiBool, OrderCommandPayload, OrderDescription,
        OrderImage, OrderWorkerStatus, StopSettings, TradeCommand, ORDER_SECTION_ALL_MASK,
    };
    use crate::state::ExchangeKind;

    pub(super) fn dummy_cfg() -> ClientConfig {
        ClientConfig {
            server_ip: "127.0.0.1".to_string(),
            server_port: 3000,
            master_key: [0; 16],
            mac_key: [0; 16],
            transport_mode: TransportMode::V0,
            client_id: 0,
            application: Default::default(),
            ntp_host: None,
            refresh: RefreshConfig {
                update_markets_every: None,
                check_tags_every: None,
            },
            market_history: crate::state::MarketHistorySizing::default(),
            allow_trade_aggregation: 0,
        }
    }

    fn ready_client() -> Client {
        let mut client = Client::new(dummy_cfg());
        client.testing_set_domain_ready(true);
        client.set_server_info(ServerInfo {
            exchange_code: Some(ExchangeCode::FGate),
            base_currency_code: Some(BaseCurrency::IDR),
            ..Default::default()
        });
        client
    }

    fn identity_client() -> Client {
        let mut client = ready_client();
        client.authorized = true;
        client.peer_app_token = 1;
        client.set_server_info(ServerInfo {
            server_version: Some(771),
            version_suffix: Some("R1".into()),
            api_key: Some("previous-public-key".into()),
            exchange_code: Some(ExchangeCode::FBinance), base_currency_code: Some(BaseCurrency::USDT),
            ..Default::default()
        });
        client
    }

    fn identity_response(uid: u64, success: bool) -> crate::commands::engine_api::EngineResponse {
        use crate::commands::registry::write_string;
        let mut data = 42_i64.to_le_bytes().to_vec();
        write_string(&mut data, "Test");
        data.push(ExchangeCode::FBinance.to_byte());
        write_string(&mut data, "Binance Futures");
        data.push(2); // Futures
        write_string(&mut data, "");
        write_string(&mut data, "USDT");
        data.push(BaseCurrency::USDT.to_byte());
        data.extend_from_slice(&771_i32.to_le_bytes());
        data.extend_from_slice(&3_i32.to_le_bytes());
        write_string(&mut data, "R2");
        crate::commands::engine_api::EngineResponse {
            ver: crate::commands::registry::CURRENT_PROTO_CMD_VER,
            request_uid: uid,
            method: crate::commands::engine_api::EngineMethod::BaseCheck,
            success,
            error_code: 0,
            error_msg: String::new(),
            data,
        }
    }

    fn identity_auth_response(uid: u64, account_id: i64) -> crate::commands::engine_api::EngineResponse {
        let mut response = identity_response(uid, true);
        response.method = EngineMethod::AuthCheck;
        response.data = account_id.to_le_bytes().to_vec();
        crate::commands::registry::write_string(&mut response.data, "account-address");
        response.data.extend_from_slice(&0i32.to_le_bytes());
        response.data.push(0);
        crate::commands::registry::write_string(&mut response.data, &account_id.to_string());
        response
    }

    fn finish_identity_auth(client: &mut Client, pending: &mut RuntimePending,
        dispatcher: &mut crate::events::EventDispatcher, account_id: i64) {
        let request = pending.server_info.as_ref().unwrap();
        assert!(request.base_info.is_some());
        let uid = request.request_uid;
        client.take_send_queues_for_test();
        client.pending_api.api_pending.dispatch(identity_auth_response(uid, account_id));
        assert!(poll_server_info(client, pending, dispatcher));
    }

    #[test]
    fn logs_subscription_defers_until_ready_and_restores_latest_choice() {
        let mut client = identity_client();
        assert!(client.subscriptions.subscription_registry.lock().active_subscriptions().server_logs);
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let (tx, rx) = runtime_channel();
        let mut deferred = VecDeque::new();
        tx.send(RuntimeCommand::Ui(UiRuntimeCommand::LogsSubscribe(false))).unwrap();
        assert_eq!(drain_commands_during_startup(&rx, &mut deferred), (false, false));
        assert!(client.subscriptions.subscription_registry.lock().active_subscriptions().server_logs);
        drain_deferred_and_live_commands(&mut client, &mut dispatcher, &rx, &mut pending, &mut deferred);
        assert!(!client.subscriptions.subscription_registry.lock().active_subscriptions().server_logs);
        let (_, high, _) = client.take_send_queues_for_test();
        assert_eq!(high.len(), 1);
        assert_eq!(high[0].data[0], 49);
        assert_eq!(&high[0].data[11..], &[0, 1]);
        assert!(high[0].encrypted);
        assert_eq!(high[0].u_key.kind, crate::commands::registry::UK_LOG_SUBSCRIPTION);
        assert_eq!(high[0].u_key.uid, 1);

        for subscribe in [false, true] {
            handle_command(
                &mut client, &mut dispatcher,
                RuntimeCommand::Ui(UiRuntimeCommand::LogsSubscribe(subscribe)), &mut pending,
            );
            client.take_send_queues_for_test();
            // Same core process, new hard session: no metadata BaseCheck.
            client.server_token += 1;
            client.restore_domain_after_reconnect();
            let (_, high, _) = client.take_send_queues_for_test();
            let logs: Vec<_> = high.iter()
                .filter(|item| item.cmd == Command::UI.to_byte() && item.data[0] == 49)
                .collect();
            assert_eq!(logs.len(), 1);
            assert_eq!(&logs[0].data[11..], &[u8::from(subscribe), 1]);
            let subscriptions = client.subscriptions.subscription_registry.lock().active_subscriptions();
            assert_eq!(subscriptions.server_logs, subscribe);
        }
    }

    #[test]
    fn server_info_refresh_skips_same_process_reconnect() {
        let mut client = identity_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
        client.authorized = false;
        client.peer_app_token = 0;
        assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
        client.server_token = 99;
        client.peer_app_token = 1;
        client.authorized = true;
        assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
        assert!(pending.server_info.is_none());
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(sliced.is_empty() && high.is_empty() && low.is_empty());
    }

    #[test]
    fn server_info_refresh_after_restart_publishes_without_repeating_init() {
        let mut client = identity_client();
        client.subscriptions.subscription_registry.lock().logs_sub = Some(false);
        let mut dispatcher = crate::events::EventDispatcher::new();
        dispatcher.set_session_identity(client.server_info().clone(), None);
        let mut pending = RuntimePending::default();
        let snapshot = RwLock::new(None);
        publish_snapshot(&dispatcher, &snapshot);
        let old = snapshot.read().clone().unwrap();
        client.peer_app_token = 2;
        client.authorized = false;
        assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
        assert!(pending.server_info.is_none());
        client.authorized = true;
        assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
        let uid = pending.server_info.as_ref().unwrap().request_uid;
        assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
        let (sliced, high, low) = client.take_send_queues_for_test();
        let sent: Vec<_> = sliced.into_iter().chain(high).chain(low).collect();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].cmd, Command::API.to_byte());
        assert_eq!(engine_request_uid(&sent[0].data), Some(uid));
        assert_eq!(engine_request_method(&sent[0].data), Some(crate::commands::engine_api::EngineMethod::BaseCheck));
        assert_eq!(&sent[0].data[18..], &[4, 0, 0, 0, 0, 0, 0, 0]);
        assert!(!client.subscriptions.subscription_registry.lock().active_subscriptions().server_logs);

        let mut response = identity_response(uid, true);
        response.data.extend_from_slice(&1u32.to_le_bytes());
        crate::commands::registry::write_string(&mut response.data, "updated-public-key");
        assert!(client.pending_api.api_pending.dispatch(response).is_none());
        assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
        assert_eq!(client.server_info().version_suffix.as_deref(), Some("R1"));
        assert!(!dispatcher.snapshot().identity_is_current());
        finish_identity_auth(&mut client, &mut pending, &mut dispatcher, 202);
        assert_eq!(dispatcher.snapshot().auth_info().unwrap().binance_account_id, 202);
        assert!(dispatcher.snapshot().identity_is_current());
        client.take_send_queues_for_test(); // Ordinary domain recovery, after both replies.
        publish_snapshot(&dispatcher, &snapshot);
        assert_eq!(snapshot.read().as_ref().unwrap().server_info(), client.server_info());
        assert_eq!(client.server_info().version_suffix.as_deref(), Some("R2"));
        assert_eq!(old.server_info().version_suffix.as_deref(), Some("R1"));
        assert_eq!(snapshot.read().as_ref().unwrap().server_info().api_key.as_deref(), Some("updated-public-key"));
        assert_eq!(old.server_info().api_key.as_deref(), Some("previous-public-key"));
        assert_eq!(client.identity.server_info_peer_app_token, 2);
        assert!(pending.server_info.is_none());
        assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(sliced.is_empty() && high.is_empty() && low.is_empty());
    }

    #[test]
    fn server_info_refresh_discards_previous_process_response_and_retries_failures() {
        let mut client = identity_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        client.peer_app_token = 2;
        poll_server_info(&mut client, &mut pending, &mut dispatcher);
        let old_uid = pending.server_info.as_ref().unwrap().request_uid;
        // The old response was decoded, but a new Hello arrived before the runtime applied it.
        client.pending_api.api_pending.dispatch(identity_response(old_uid, true));
        client.peer_app_token = 3;
        assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
        assert_eq!(client.server_info().version_suffix.as_deref(), Some("R1"));
        assert_eq!(client.server_info().api_key.as_deref(), Some("previous-public-key"));
        let failed_uid = pending.server_info.as_ref().unwrap().request_uid;
        assert_ne!(old_uid, failed_uid);
        assert!(!client.pending_api.api_pending.contains(old_uid));
        client.pending_api.api_pending.dispatch(identity_response(failed_uid, false));
        for _ in 0..3 {
            assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
            assert_eq!(pending.server_info.as_ref().unwrap().request_uid, failed_uid);
        }
        pending.server_info.as_mut().unwrap().deadline = Instant::now();
        assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
        let lost_uid = pending.server_info.as_ref().unwrap().request_uid;
        assert_ne!(lost_uid, failed_uid);
        assert!(client.pending_api.api_pending.contains(lost_uid));
        pending.server_info.as_mut().unwrap().deadline = Instant::now();
        assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
        assert!(!client.pending_api.api_pending.contains(lost_uid));
        let uid = pending.server_info.as_ref().unwrap().request_uid;
        assert_ne!(uid, lost_uid);
        assert!(client.pending_api.api_pending.dispatch(identity_response(lost_uid, true)).is_some());

        // Downgrading to a core without the tail must clear the old suffix, not retain R1.
        let mut response = identity_response(uid, true);
        response.data.truncate(response.data.len() - 4);
        client.pending_api.api_pending.dispatch(response);
        assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
        finish_identity_auth(&mut client, &mut pending, &mut dispatcher, 202);
        assert_eq!(client.server_info().server_version, Some(771));
        assert_eq!(client.server_info().version_suffix, None);
        assert_eq!(client.server_info().api_key, None);
        assert_eq!(client.identity.server_info_peer_app_token, 3);
    }

    fn seed_runtime_order(
        dispatcher: &mut crate::events::EventDispatcher,
        uid: u64,
        status: OrderWorkerStatus,
        revision: u64,
    ) {
        let desc = OrderDescription::for_test("DOGEUSDT", false, false);
        let mut state = CanonicalOrderState::default();
        state.0[0] = status.to_byte();
        let command = TradeCommand::OrderImage(OrderImage {
            header: BaseCommandHeader {
                cmd_id: 41,
                ver: crate::commands::registry::CURRENT_PROTO_CMD_VER,
                uid,
            },
            state_rev: revision,
            desc: desc.clone(),
            section_mask: ORDER_SECTION_ALL_MASK,
            state: state.clone(),
        });
        let mut events = Vec::new();
        let mut repairs = Vec::new();
        dispatcher.orders_mut().apply_protocol(
            command,
            1_000,
            1,
            2,
            0.0,
            &|_| true,
            &mut |event| events.push(event),
            &mut repairs,
        );
        assert!(repairs.is_empty());
        assert!(dispatcher.orders().get(uid).is_some());
    }

    fn write_str8(out: &mut Vec<u8>, value: &str) {
        out.push(value.len() as u8);
        out.extend_from_slice(value.as_bytes());
    }

    fn comment_strategy_schema_packet(kinds: &[&str]) -> Vec<u8> {
        use flate2::write::DeflateEncoder;
        use flate2::Compression;
        use std::io::Write;

        let mut body = Vec::new();
        body.push(crate::commands::strategy_schema::SCHEMA_FORMAT_VERSION);
        body.push(kinds.len() as u8);
        for (i, name) in kinds.iter().enumerate() {
            body.push(i as u8 + 1);
            write_str8(&mut body, name);
        }
        body.extend_from_slice(&1u16.to_le_bytes()); // field_count
        write_str8(&mut body, "Comment");
        body.push(crate::commands::strategy_serializer::TID_STRING);
        body.push(0);
        body.push((1 << kinds.len()) - 1); // visible for all fixture kinds

        let mut encoder = DeflateEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&body).unwrap();
        let data = encoder.finish().unwrap();

        let mut payload = Vec::new();
        payload.push(8); // TStratSchema
        payload.extend_from_slice(&crate::commands::registry::CURRENT_PROTO_CMD_VER.to_le_bytes());
        payload.extend_from_slice(&1u64.to_le_bytes());
        payload.extend_from_slice(&(data.len() as u32).to_le_bytes());
        payload.extend_from_slice(&data);
        payload
    }

    fn apply_comment_strategy_schema(dispatcher: &mut crate::events::EventDispatcher) {
        let payload = comment_strategy_schema_packet(&["Kind1"]);
        let mut out = Vec::new();
        dispatcher.dispatch_into(Command::Strat, &payload, 0, &mut out);
        assert!(out.iter().any(|ev| {
            matches!(
                ev,
                crate::events::Event::Strat(crate::state::StratEvent::SchemaApplied {
                    kind_count: 1,
                    field_count: 1,
                    ..
                })
            )
        }));
    }

    #[test]
    fn cancel_all_buys_sends_core_action_and_legacy_entries_only() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        for (uid, status) in [(101, OrderWorkerStatus::BuySet), (102, OrderWorkerStatus::None),
            (103, OrderWorkerStatus::SellSet), (104, OrderWorkerStatus::BuyDone)] {
            seed_runtime_order(&mut dispatcher, uid, status, 1);
        }
        assert!(handle_trade_action(&mut client, &mut dispatcher, RuntimeTradeCommandKind::CancelAllBuys).unwrap());
        let (_, high, _) = client.take_send_queues_for_test();
        let commands: Vec<_> = high.iter().map(|p| match TradeCommand::parse(&p.data).unwrap() {
            TradeCommand::OrderCommand(cmd) => cmd.payload,
            other => panic!("unexpected: {other:?}"),
        }).collect();
        assert_eq!(commands.len(), 3);
        assert!(matches!(commands[0], OrderCommandPayload::CancelAllBuys));
        assert!(commands.iter().any(|p| matches!(p, OrderCommandPayload::CancelBuy { order_id: 101 })));
        assert!(commands.iter().any(|p| matches!(p, OrderCommandPayload::PendingCancel { order_id: 102 })));
        assert!(dispatcher.orders().get(102).unwrap().pending_cancel);
        assert!(!dispatcher.orders().get(103).unwrap().pending_cancel);
        // Even an empty/stale retained order list must reach the core.
        let mut empty = crate::events::EventDispatcher::new();
        assert!(!handle_trade_action(&mut client, &mut empty, RuntimeTradeCommandKind::CancelAllBuys).unwrap());
        assert_eq!(client.take_send_queues_for_test().1.len(), 1);
        client.testing_set_domain_ready(false);
        assert!(!handle_trade_action(&mut client, &mut empty, RuntimeTradeCommandKind::CancelAllBuys).unwrap());
        assert!(client.take_send_queues_for_test().1.is_empty());
    }

    #[test]
    fn exchange_buy_cancellation_queues_one_ui_command_without_local_cancellations() {
        for with_orders in [false, true] {
            let mut client = ready_client();
            let mut dispatcher = crate::events::EventDispatcher::new();
            let orders = [(101, OrderWorkerStatus::BuySet), (102, OrderWorkerStatus::None),
                (103, OrderWorkerStatus::SellSet)];
            if with_orders {
                for (uid, status) in orders { seed_runtime_order(&mut dispatcher, uid, status, 1); }
            }
            let (tx, rx) = runtime_channel();
            crate::client::MoonTrade { tx }.cancel_all_exchange_buys().unwrap();
            let RuntimeCommand::TradeAction(kind) = rx.try_recv().unwrap() else { panic!("trade intent expected") };
            assert!(!handle_trade_action(&mut client, &mut dispatcher, kind).unwrap());
            let (sliced, high, low) = client.take_send_queues_for_test();
            assert!(sliced.is_empty() && low.is_empty());
            assert_eq!(high.len(), 1, "no addressed fallback or duplicate cancellation");
            assert_eq!(high[0].cmd, Command::UI.to_byte());
            assert!(high[0].encrypted);
            assert!(matches!(crate::commands::ui::UICommand::parse(&high[0].data),
                Some(crate::commands::ui::UICommand::CancelAllExchangeBuys { .. })));
            if with_orders {
                for (uid, status) in orders {
                    let order = dispatcher.orders().get(uid).unwrap();
                    assert_eq!(order.status, status);
                    assert!(!order.pending_cancel);
                }
            }
            client.testing_set_domain_ready(false);
            assert!(!handle_trade_action(&mut client, &mut dispatcher,
                RuntimeTradeCommandKind::CancelAllExchangeBuys).unwrap());
            assert!(client.take_send_queues_for_test().1.is_empty());
        }
    }

    #[test]
    fn moon_trade_new_order_builds_v4_start_command() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        market_switch::seed_market(&mut dispatcher, "DOGEUSDT");
        let mut stops = StopSettings::disabled()
            .with_stop_loss_percent(2.5, 0.1)
            .with_take_profit_price(15.0);

        let changed = handle_trade_action(
            &mut client,
            &mut dispatcher,
            RuntimeTradeCommandKind::NewOrder {
                params: NewOrderParams::new("DOGEUSDT", OrderSide::Short, 12.5, 0.25)
                    .with_strategy_id(42)
                    .with_planned_sell_price(15.0)
                    .with_market_stop(true)
                    .with_stops(stops),
                request_uid: 0xCAFE_BABE,
            },
        )
        .expect("v4 start command does not need legacy route bytes");

        assert!(!changed);
        stops.take_profit_changed = DelphiBool::TRUE;
        let (_, high, _) = client.take_send_queues_for_test();
        assert_eq!(high.len(), 1);
        match TradeCommand::parse(&high[0].data).expect("valid new order") {
            TradeCommand::OrderCommand(cmd) => match cmd.payload {
                OrderCommandPayload::Start {
                    market_name,
                    is_short,
                    use_market_stop,
                    strategy_id,
                    size,
                    price,
                    planned_sell_price,
                    stops: sent_stops,
                } => {
                    assert_eq!(cmd.header.uid, 0xCAFE_BABE);
                    assert_eq!(market_name, "DOGEUSDT");
                    assert!(is_short && use_market_stop);
                    assert_eq!(strategy_id, 42);
                    assert_eq!(size, 0.25);
                    assert_eq!(price, 12.5);
                    assert_eq!(planned_sell_price, 15.0);
                    assert_eq!(sent_stops, Some(stops));
                }
                other => panic!("unexpected order payload: {other:?}"),
            },
            other => panic!("unexpected trade command: {other:?}"),
        }
    }

    #[test]
    fn moon_trade_new_pending_order_builds_v4_start_pending_command() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        market_switch::seed_market(&mut dispatcher, "ETHUSDT");
        let mut stops = StopSettings::disabled().with_stop_loss_fixed(2000.0, 0.2);

        let changed = handle_trade_action(
            &mut client,
            &mut dispatcher,
            RuntimeTradeCommandKind::NewPendingOrder {
                params: PendingOrderParams::new("ETHUSDT", OrderSide::Long, 2100.0, 250.0)
                    .with_strategy_id(42)
                    .with_planned_sell_price(2200.0)
                    .with_market_stop(true)
                    .with_stops(stops),
                request_uid: 0xCAFE_BABF,
            },
        )
        .expect("v4 pending command does not need legacy route bytes");

        assert!(!changed);
        stops.take_profit_changed = DelphiBool::TRUE;
        let (_, high, _) = client.take_send_queues_for_test();
        assert_eq!(high.len(), 1);
        match TradeCommand::parse(&high[0].data).expect("valid pending order") {
            TradeCommand::OrderCommand(cmd) => match cmd.payload {
                OrderCommandPayload::StartPending {
                    market_name,
                    is_short,
                    use_market_stop,
                    strategy_id,
                    size,
                    trigger_price,
                    planned_sell_price,
                    stops: sent_stops,
                } => {
                    assert_eq!(cmd.header.uid, 0xCAFE_BABF);
                    assert_eq!(market_name, "ETHUSDT");
                    assert!(!is_short && use_market_stop);
                    assert_eq!(strategy_id, 42);
                    assert_eq!(size, 250.0);
                    assert_eq!(trigger_price, 2100.0);
                    assert_eq!(planned_sell_price, 2200.0);
                    assert_eq!(sent_stops, Some(stops));
                }
                other => panic!("unexpected order payload: {other:?}"),
            },
            other => panic!("unexpected trade command: {other:?}"),
        }
    }

    #[test]
    fn moon_trade_bare_orders_keep_absent_and_disabled_stops_distinct() {
        for pending in [false, true] {
            for stops in [None, Some(StopSettings::disabled())] {
                let mut client = ready_client();
                let mut dispatcher = crate::events::EventDispatcher::new();
                market_switch::seed_market(&mut dispatcher, "ETHUSDT");
                let request_uid = 0xCAFE_BAC0;
                let kind = if pending {
                    let mut params = PendingOrderParams::new("ETHUSDT", OrderSide::Long, 2100.0, 250.0);
                    params.stops = stops;
                    RuntimeTradeCommandKind::NewPendingOrder { params, request_uid }
                } else {
                    let mut params = NewOrderParams::new("ETHUSDT", OrderSide::Long, 2100.0, 250.0);
                    params.stops = stops;
                    RuntimeTradeCommandKind::NewOrder { params, request_uid }
                };
                handle_trade_action(&mut client, &mut dispatcher, kind).unwrap();

                let (sliced, high, low) = client.take_send_queues_for_test();
                assert!(low.is_empty() && sliced.is_empty());
                assert_eq!(high.len(), 1, "no separate settings or stop commands");
                let expected = stops.map(|mut stops| {
                    stops.take_profit_changed = DelphiBool::TRUE;
                    stops
                });
                match TradeCommand::parse(&high[0].data).expect("valid bare order") {
                    TradeCommand::OrderCommand(cmd) => match cmd.payload {
                        OrderCommandPayload::Start { strategy_id, stops, .. }
                        | OrderCommandPayload::StartPending { strategy_id, stops, .. } => {
                            assert_eq!(strategy_id, 0);
                            assert_eq!(stops, expected);
                        }
                        other => panic!("unexpected order payload: {other:?}"),
                    },
                    other => panic!("unexpected trade command: {other:?}"),
                }
            }
        }
    }

    #[test]
    fn runtime_update_stops_sends_for_tracked_server_order() {
        let uid = 0x5151;
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        seed_runtime_order(&mut dispatcher, uid, OrderWorkerStatus::BuySet, 1);

        let stops = StopSettings {
            stop_loss_on: DelphiBool::TRUE,
            sl_level: 12.5,
            use_take_profit: DelphiBool::TRUE,
            take_profit: 15.0,
            ..StopSettings::default()
        };
        let mut pending = RuntimePending::default();
        assert!(handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::OrderAction(RuntimeCommandKind::UpdateStops { uid, stops }),
            &mut pending
        ));

        let (_, high, _) = client.take_send_queues_for_test();
        assert_eq!(high.len(), 1);
        match TradeCommand::parse(&high[0].data).expect("valid stops update") {
            TradeCommand::OrderCommand(cmd) => match cmd.payload {
                OrderCommandPayload::Stops { order_id, stops } => {
                    assert_eq!(order_id, uid);
                    assert!(bool::from(stops.stop_loss_on));
                    assert_eq!(stops.sl_level, 12.5);
                    assert!(bool::from(stops.use_take_profit));
                    assert_eq!(stops.take_profit, 15.0);
                    assert!(
                        bool::from(stops.take_profit_changed),
                        "runtime derives the TP latch before sending"
                    );
                }
                other => panic!("unexpected order payload: {other:?}"),
            },
            other => panic!("unexpected trade command: {other:?}"),
        }
    }

    #[test]
    fn runtime_update_vstop_sends_for_tracked_server_order() {
        let uid = 0x5252;
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        seed_runtime_order(&mut dispatcher, uid, OrderWorkerStatus::SellSet, 1);

        let mut pending = RuntimePending::default();
        assert!(handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::OrderAction(RuntimeCommandKind::UpdateVStop {
                uid,
                params: VStopParams::percent(12.5, 100.0),
            }),
            &mut pending
        ));

        let (_, high, _) = client.take_send_queues_for_test();
        assert_eq!(high.len(), 1);
        match TradeCommand::parse(&high[0].data).expect("valid VStop update") {
            TradeCommand::OrderCommand(cmd) => match cmd.payload {
                OrderCommandPayload::VStop {
                    order_id,
                    enabled,
                    fixed,
                    level,
                    volume,
                } => {
                    assert_eq!(order_id, uid);
                    assert!(enabled);
                    assert!(!fixed);
                    assert_eq!(level, 12.5);
                    assert_eq!(volume, 100.0);
                }
                other => panic!("unexpected order payload: {other:?}"),
            },
            other => panic!("unexpected trade command: {other:?}"),
        }
    }

    #[test]
    fn report_trace_request_waits_for_init_and_timeout_releases_it() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let (tx, rx) = runtime_channel();
        let reports = super::super::handles::MoonReports { tx };
        let ticket = reports.request_traces(-99).unwrap();
        let mut deferred = VecDeque::new();
        assert_eq!(drain_commands_during_startup(&rx, &mut deferred), (false, false));
        assert_eq!(deferred.len(), 1);
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(sliced.is_empty() && high.is_empty() && low.is_empty());
        dispatcher.tick_trace_timeouts(Instant::now() + Duration::from_secs(60));
        assert!(dispatcher.take_queued_events().is_empty());
        drain_deferred_and_live_commands(&mut client, &mut dispatcher, &rx, &mut pending, &mut deferred);
        assert_eq!(client.take_send_queues_for_test().1.len(), 1);
        dispatcher.tick_trace_timeouts(Instant::now() + Duration::from_secs(60));
        assert!(matches!(dispatcher.take_queued_events().as_slice(),
            [crate::Event::Report(crate::ReportEvent::TraceFailed { ticket: actual, .. })] if *actual == ticket));
        let retry = reports.request_traces(-99).unwrap();
        assert_ne!(retry, ticket);
        handle_command(&mut client, &mut dispatcher, rx.try_recv().unwrap(), &mut pending);
        assert_eq!(client.take_send_queues_for_test().1.len(), 1);
    }

    #[test]
    fn runtime_report_traces_use_high_queue_and_coalesce_only_same_report() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let (tx, rx) = runtime_channel();
        let reports = super::super::handles::MoonReports { tx };
        let first = reports.request_traces(i64::MIN).unwrap();
        let second = reports.request_traces(99).unwrap();
        let repeated = reports.request_traces(i64::MIN).unwrap();
        assert_ne!(first.request_id, repeated.request_id);
        while let Ok(command) = rx.try_recv() {
            assert!(!handle_command(&mut client, &mut dispatcher, command, &mut pending));
        }
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(sliced.is_empty() && low.is_empty());
        assert_eq!(high.len(), 2);
        for (wire, expected) in high.iter().zip([first, second]) {
            let TradeCommand::ReportTraceRequest(request) = TradeCommand::parse(&wire.data).unwrap() else {
                panic!("not a report trace request");
            };
            assert_eq!(request.header.uid, expected.request_id);
            assert_eq!(request.report_uid, expected.report_uid);
        }
    }

    #[test]
    fn report_changes_keep_the_selected_epoch_and_uid_in_every_sliced_batch() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let (tx, rx) = runtime_channel();
        let reports = super::super::handles::MoonReports { tx };
        assert!(reports.delete_rows(0, &[], &[123]).is_err());
        assert!(reports.restore_rows(-73, &[], &[]).unwrap().is_empty());
        assert!(rx.try_recv().is_err());

        let ids: Vec<_> = (1..=123).collect();
        let hide = reports.delete_rows(-73, &[], &ids).unwrap();
        let restore = reports.restore_rows(19, &[], &[123]).unwrap();
        assert_eq!(hide.len(), 2);
        assert_eq!(restore.len(), 1);
        assert_ne!(hide[0].request_uid, hide[1].request_uid);
        while let Ok(command) = rx.try_recv() {
            assert!(!handle_command(&mut client, &mut dispatcher, command, &mut pending));
        }
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(high.is_empty() && low.is_empty());
        assert_eq!(sliced.len(), 3);
        for (wire, batch) in sliced.iter().zip(hide.iter().chain(restore.iter())) {
            let TradeCommand::ReportSetRowsDeleted(command) = TradeCommand::parse(&wire.data).unwrap() else {
                panic!("not a report mutation");
            };
            assert_eq!(command.header.ver, 5);
            assert_ne!(batch.request_uid, 0);
            assert_eq!(command.header.uid, batch.request_uid);
            assert_eq!(command.epoch, if batch.deleted { -73 } else { 19 });
            assert_eq!(command.epoch, batch.epoch);
            assert_eq!(command.deleted, batch.deleted);
            assert_eq!(command.singles, batch.singles.as_ref());
        }
    }

    #[test]
    fn moon_trade_returns_route_error_before_base_check_fields() {
        let mut client = Client::new(dummy_cfg());
        client.testing_set_domain_ready(true);
        let mut dispatcher = crate::events::EventDispatcher::new();

        let err = handle_trade_action(
            &mut client,
            &mut dispatcher,
            RuntimeTradeCommandKind::Penalty {
                market_name: "DOGEUSDT".to_string(),
            },
        )
        .expect_err("new Client has no BaseCheck route");

        assert!(err.missing_exchange_code);
        assert!(err.missing_base_currency_code);
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(sliced.is_empty() && high.is_empty() && low.is_empty());
    }

    #[test]
    fn auto_candles_snapshot_is_one_shot_for_current_trades_scope() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();

        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::SubscribeAllTrades(false),
            &mut pending,
        );
        assert!(pending.auto_candles_requested);
        assert_eq!(pending.auto_candles.len(), 1);

        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::SubscribeAllTrades(false),
            &mut pending,
        );
        assert_eq!(
            pending.auto_candles.len(),
            1,
            "same trades scope must not schedule duplicate full candles requests"
        );

        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::UnsubscribeAllTrades,
            &mut pending,
        );
        assert!(!pending.auto_candles_requested);
        assert!(pending.auto_candles.is_empty());
        assert!(pending.auto_candles_apply.is_empty());
        assert!(pending.auto_candles_scope.is_none());
    }

    #[cfg(feature = "trade-feed")]
    #[test]
    fn trade_feed_keeps_subscription_and_screener_snapshot_across_chart_changes() {
        use crate::state::MarketHistoryTicket;
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let config = || crate::TradeFeedConfig::new(crate::TradeRowKinds::MM_ORDERS, 8.try_into().unwrap());
        let (plan, _reader) = crate::trade_feed::FeedScope::new(config());
        handle_command(&mut client, &mut dispatcher, RuntimeCommand::SubscribeFeed(plan), &mut pending);
        assert!(client.trade_storage_intent().unwrap().retain_mm_orders);
        assert!(!pending.auto_candles_requested);
        assert_eq!(client.take_send_queues_for_test().0.len(), 1);
        let (plan, _reader) = crate::trade_feed::FeedScope::new(config().with_analytics());
        handle_command(&mut client, &mut dispatcher, RuntimeCommand::SubscribeFeed(plan), &mut pending);
        let uid = pending.auto_candles[0].uid;
        assert_eq!(client.take_send_queues_for_test().0.len(), 1);
        let archive = |id| RuntimeCommand::MarketHistory(
            MarketHistoryTicket::new("BTCUSDT".into(), id), EngineMethod::RequestMarketHistory,
        );
        handle_command(&mut client, &mut dispatcher, archive(1), &mut pending);
        assert!(pending.market_history.is_empty());
        let charts = RuntimeCommand::TradeCharts(["BTCUSDT".into()].into_iter().collect());
        handle_command(&mut client, &mut dispatcher, charts, &mut pending);
        handle_command(&mut client, &mut dispatcher, archive(2), &mut pending);
        assert_eq!(pending.market_history.len(), 1);
        handle_command(&mut client, &mut dispatcher, RuntimeCommand::TradeCharts(Default::default()), &mut pending);
        assert!(pending.market_history.is_empty());
        assert_eq!(pending.auto_candles[0].uid, uid);
        assert_eq!(client.take_send_queues_for_test().0.len(), 1, "only the archive");
        let original = client.trade_storage_intent().unwrap();
        client.server_token += 1;
        client.restore_registry_subscriptions();
        assert_eq!(client.take_send_queues_for_test().0.len(), 1, "resubscribe after reconnect");
        let replayed = client.trade_storage_intent().unwrap();
        assert!(replayed.retain_mm_orders);
        assert_eq!(replayed.scope, original.scope);
        handle_command(&mut client, &mut dispatcher, RuntimeCommand::UnsubscribeAllTrades, &mut pending);
        assert!(client.trade_storage_intent().is_none());
    }

    #[test]
    fn compact_capture_queues_charts_without_readers_and_cancels_forgotten_markets() {
        use crate::state::{MarketHistoryEvent, MarketHistorySizing, MarketHistoryTicket};
        let mut client = ready_client();
        client.cfg.market_history = MarketHistorySizing::Compact;
        let mut dispatcher = crate::events::EventDispatcher::new();
        dispatcher.set_market_history_sizing(MarketHistorySizing::Compact);
        let mut pending = RuntimePending::default();
        handle_command(
            &mut client, &mut dispatcher,
            RuntimeCommand::SubscribeTradesFor {
                want_mm: false,
                markets: vec!["BTCUSDT".into(), "ETHUSDT".into()],
            },
            &mut pending,
        );
        assert!(dispatcher.market_history_readers("BTCUSDT").is_none());
        for (market, id) in [("BTCUSDT", 1), ("ETHUSDT", 2)] {
            handle_command(
                &mut client, &mut dispatcher,
                RuntimeCommand::MarketHistory(MarketHistoryTicket::new(market.into(), id), EngineMethod::RequestMarketHistory),
                &mut pending,
            );
        }
        assert_eq!(pending.market_history.len(), 2);
        assert_eq!(client.pending_api.pending_market_history.len(), 2);
        assert!(!pending.auto_candles_requested && pending.auto_candles.is_empty());
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(high.is_empty() && low.is_empty());
        assert_eq!(sliced.len(), 3, "one subscription and two archives, no full candles");

        handle_command(
            &mut client, &mut dispatcher,
            RuntimeCommand::SubscribeTradesFor { want_mm: false, markets: vec!["ETHUSDT".into()] },
            &mut pending,
        );
        assert_eq!(pending.market_history.len(), 1);
        assert_eq!(pending.market_history[0].ticket.id(), 2);
        assert_eq!(client.pending_api.pending_market_history.len(), 1);
        assert!(matches!(
            dispatcher.take_queued_events().as_slice(),
            [crate::Event::MarketHistory(MarketHistoryEvent::Failed { ticket, .. })] if ticket.id() == 1
        ));

        let (tx, rx) = mpsc::sync_channel(1);
        pending.market_history_apply.push(PendingMarketHistoryApply {
            heatmap_rows: None,
            ticket: MarketHistoryTicket::new("ETHUSDT".into(), 3),
            rx,
        });
        handle_command(&mut client, &mut dispatcher, RuntimeCommand::UnsubscribeAllTrades, &mut pending);
        assert!(pending.market_history.is_empty() && pending.market_history_apply.is_empty());
        assert!(client.pending_api.pending_market_history.is_empty());
        assert!(tx.send(Ok(Default::default())).is_err());
        assert_eq!(dispatcher.take_queued_events().len(), 2);
        handle_command(
            &mut client, &mut dispatcher,
            RuntimeCommand::MarketHistory(MarketHistoryTicket::new("ETHUSDT".into(), 4), EngineMethod::RequestMarketHistory),
            &mut pending,
        );
        assert!(pending.market_history.is_empty());
        assert!(matches!(
            dispatcher.take_queued_events().as_slice(),
            [crate::Event::MarketHistory(MarketHistoryEvent::Failed { ticket, .. })] if ticket.id() == 4
        ));
    }

    #[test]
    fn runtime_unsubscribe_without_local_subscription_reaches_wire_queue() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();

        assert!(!handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::UnsubscribeAllTrades,
            &mut pending,
        ));

        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(high.is_empty() && low.is_empty());
        assert_eq!(sliced.len(), 1);
        assert_eq!(sliced[0].cmd, Command::API.to_byte());
        assert_eq!(
            sliced[0].data.get(11).copied(),
            Some(crate::commands::engine_api::EngineMethod::UnsubscribeAllTrades.to_byte())
        );
    }

    #[test]
    fn chart_retry_preserves_source_ticket_and_exact_market_name() {
        use crate::state::MarketHistoryTicket;
        for (method, heatmap) in [
            (EngineMethod::RequestMarketHistory, false),
            (EngineMethod::RequestMarketHistory, true),
            (EngineMethod::RequestServerChart, false),
        ] {
            let mut client = ready_client();
            let mut dispatcher = crate::events::EventDispatcher::new();
            let mut pending = RuntimePending::default();
            let name = "BTC_USDT";
            handle_command(&mut client, &mut dispatcher, RuntimeCommand::SubscribeTradesFor {
                want_mm: false, markets: vec![name.into()],
            }, &mut pending);
            client.take_send_queues_for_test();
            let ticket = MarketHistoryTicket::chart(name.into(), 42, heatmap);
            handle_command(&mut client, &mut dispatcher,
                RuntimeCommand::MarketHistory(ticket.clone(), method), &mut pending);
            let old_uid = pending.market_history[0].uid;
            let (initial, _, _) = client.take_send_queues_for_test();
            // Progress of this download extends the wait before any complete chunk exists.
            client._start = Instant::now() - Duration::from_secs(30);
            pending.market_history[0].deadline = Instant::now() - Duration::from_secs(1);
            pending.market_history[0].progress.mark_fragment(29_000);
            assert!(!poll_market_history(&mut client, &mut pending, &mut dispatcher));
            assert_eq!(pending.market_history[0].uid, old_uid);
            // Once genuinely idle, retry the same source under a new wire UID.
            client._start -= Duration::from_secs(30);
            pending.market_history[0].deadline = Instant::now() - Duration::from_secs(1);
            assert!(!poll_market_history(&mut client, &mut pending, &mut dispatcher));
            let current = &pending.market_history[0];
            assert_ne!(current.uid, old_uid);
            assert_eq!(current.ticket, ticket);
            assert_eq!(current.method, method);
            assert!(!client.pending_api.pending_market_history.contains_key(&old_uid));
            let (retry, high, low) = client.take_send_queues_for_test();
            assert!(high.is_empty() && low.is_empty());
            assert_eq!(initial.len(), 1);
            assert_eq!(retry.len(), 1);
            for request in initial.iter().chain(&retry) {
                assert_eq!(request.data[0], 6);
                assert_eq!(engine_request_method(&request.data), Some(method));
                let mut expected = Vec::new();
                crate::commands::registry::write_string(&mut expected, name);
                expected.extend_from_slice(&[0; 4]);
                expected.extend_from_slice(&i32::from(heatmap).to_le_bytes());
                if heatmap { expected.push(1); }
                assert_eq!(&request.data[12..], &expected);
            }
            let downloaded_uid = pending.market_history[0].uid;
            pending.market_history[0].progress.mark_downloaded();
            pending.market_history[0].deadline = Instant::now() - Duration::from_secs(600);
            assert!(!poll_market_history(&mut client, &mut pending, &mut dispatcher));
            assert_eq!(pending.market_history[0].uid, downloaded_uid);
            let (sliced, high, low) = client.take_send_queues_for_test();
            assert!(sliced.is_empty() && high.is_empty() && low.is_empty());
            assert!(dispatcher.take_queued_events().is_empty());
        }
    }

    #[test]
    fn server_chart_refusal_finishes_request_without_applying_or_retrying() {
        use crate::commands::engine_api::EngineResponse;
        use crate::state::{MarketHistoryEvent, MarketHistoryTicket};
        for (code, message) in [
            (403, "ChartServer access denied"),
            (404, "Market not found on core"),
            (404, "Market not found on ChartServer"),
            (503, "Four chart downloads are already active"),
            (504, "ChartServer timeout: body, received 12345 bytes"),
        ] {
            let mut client = ready_client();
            let mut dispatcher = crate::events::EventDispatcher::new();
            let mut pending = RuntimePending::default();
            handle_command(&mut client, &mut dispatcher, RuntimeCommand::SubscribeTradesFor {
                want_mm: false, markets: vec!["BTCUSDT".into()],
            }, &mut pending);
            let ticket = MarketHistoryTicket::new("BTCUSDT".into(), 42);
            handle_command(&mut client, &mut dispatcher,
                RuntimeCommand::MarketHistory(ticket.clone(), EngineMethod::RequestServerChart), &mut pending);
            let uid = pending.market_history[0].uid;
            pending.market_history[0].deadline = Instant::now() - Duration::from_secs(1);
            client.take_send_queues_for_test();
            let response = EngineResponse {
                ver: 3, request_uid: uid, method: EngineMethod::RequestServerChart,
                success: false, error_code: code, error_msg: message.into(), data: Vec::new(),
            };
            assert!(Client::handle_market_history_chunk_in_pending(
                &mut client.pending_api, &response, Vec::new().into()));
            assert!(poll_market_history(&mut client, &mut pending, &mut dispatcher));
            assert!(matches!(dispatcher.take_queued_events().as_slice(),
                [crate::Event::MarketHistory(MarketHistoryEvent::Failed { ticket: actual, error })]
                if actual == &ticket && error == &format!("RequestServerChart failed with code {code}: {message}")));
            assert!(client.pending_api.pending_market_history.is_empty());
            assert!(pending.market_history.is_empty() && pending.market_history_apply.is_empty());
            assert!(!poll_market_history(&mut client, &mut pending, &mut dispatcher));
            let (sliced, high, low) = client.take_send_queues_for_test();
            assert!(sliced.is_empty() && high.is_empty() && low.is_empty());
            assert!(client.subscriptions.subscription_registry.lock().active_subscriptions()
                .all_trades.is_some(), "a refused download must not cancel the live chart subscription");
        }
    }

    #[test]
    fn compact_reselection_ignores_previous_chart_chunks() {
        use crate::commands::engine_api::{EngineMethod, EngineResponse};
        use crate::state::{MarketHistorySizing, MarketHistoryTicket};
        let mut client = ready_client();
        client.cfg.market_history = MarketHistorySizing::Compact;
        let mut dispatcher = crate::events::EventDispatcher::new();
        dispatcher.set_market_history_sizing(MarketHistorySizing::Compact);
        let mut pending = RuntimePending::default();
        let subscribe = || RuntimeCommand::SubscribeTradesFor {
            want_mm: false,
            markets: vec!["BTCUSDT".into()],
        };
        let chart = |id| RuntimeCommand::MarketHistory(MarketHistoryTicket::new("BTCUSDT".into(), id), EngineMethod::RequestMarketHistory);
        handle_command(&mut client, &mut dispatcher, subscribe(), &mut pending);
        handle_command(&mut client, &mut dispatcher, chart(1), &mut pending);
        let old_uid = pending.market_history[0].uid;
        handle_command(&mut client, &mut dispatcher, RuntimeCommand::UnsubscribeAllTrades, &mut pending);
        dispatcher.take_queued_events();
        handle_command(&mut client, &mut dispatcher, subscribe(), &mut pending);
        handle_command(&mut client, &mut dispatcher, chart(2), &mut pending);
        let current = &pending.market_history[0];
        assert_ne!(current.uid, old_uid);
        assert_eq!(current.progress.generation(), 0);
        let old_response = EngineResponse {
            ver: 1,
            request_uid: old_uid,
            method: EngineMethod::RequestMarketHistory,
            success: true,
            error_code: 0,
            error_msg: String::new(),
            data: vec![0, 0, 1, 0, 0],
        };
        assert!(!Client::handle_market_history_chunk_in_pending(
            &mut client.pending_api,
            &old_response,
            old_response.data.clone().into()
        ));
        assert!(!poll_market_history(&mut client, &mut pending, &mut dispatcher));
        assert_eq!(pending.market_history.len(), 1);
        assert_eq!(pending.market_history[0].ticket.id(), 2);
        assert_eq!(pending.market_history[0].progress.generation(), 0);
        assert!(dispatcher.take_queued_events().is_empty());
        assert!(pending.auto_candles.is_empty());
    }

    #[test]
    fn init_time_trades_scope_schedules_auto_candles_when_runtime_starts() {
        let mut client = ready_client();
        client.subscribe_all_trades(false);
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();

        sync_runtime_trade_storage_scope(&client, &mut dispatcher);
        schedule_auto_candles_snapshot(&mut client, &mut pending);

        assert!(pending.auto_candles_requested);
        assert_eq!(pending.auto_candles.len(), 1);
    }

    #[test]
    fn auto_candles_timeout_cleans_chunk_collector_and_allows_retry() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();

        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::SubscribeAllTrades(false),
            &mut pending,
        );
        let uid = pending.auto_candles[0].uid;
        assert!(client.pending_api.pending_candles.contains_key(&uid));
        pending.auto_candles[0].deadline = Instant::now() - std::time::Duration::from_millis(1);

        assert!(poll_auto_candles(
            &mut client,
            &mut pending,
            &mut dispatcher
        ));
        assert!(!pending.auto_candles_requested);
        assert!(pending.auto_candles.is_empty());
        assert!(!client.pending_api.pending_candles.contains_key(&uid));
        match dispatcher.take_queued_events().as_slice() {
            [crate::events::Event::CandlesSnapshot(crate::state::CandlesSnapshotEvent::Failed {
                request_uid: Some(failed_uid),
                error,
            })] => {
                assert_eq!(*failed_uid, uid);
                assert!(error.contains("timed out"));
            }
            other => panic!("unexpected events: {other:?}"),
        }

        schedule_auto_candles_snapshot(&mut client, &mut pending);
        assert!(pending.auto_candles_requested);
        assert_eq!(pending.auto_candles.len(), 1);
    }

    #[test]
    fn wide_data_progress_extends_own_wait_using_data_time_not_late_binding_time() {
        let mut client = ready_client();
        client._start = Instant::now() - Duration::from_secs(40);
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        handle_command(&mut client, &mut dispatcher, RuntimeCommand::SubscribeAllTrades(false), &mut pending);
        let uid = pending.auto_candles[0].uid;
        let original = client._start + Duration::from_secs(15);
        pending.auto_candles[0].deadline = original;
        pending.auto_candles[0].progress.mark_fragment(30_000);
        assert!(!poll_auto_candles(&mut client, &mut pending, &mut dispatcher));
        assert_eq!(pending.auto_candles[0].deadline, client._start + Duration::from_secs(45));
        pending.auto_candles[0].progress.mark_fragment(20_000);
        assert!(!poll_auto_candles(&mut client, &mut pending, &mut dispatcher));
        assert_eq!(pending.auto_candles[0].uid, uid);
        assert_eq!(pending.auto_candles[0].deadline, client._start + Duration::from_secs(45));
        // An old DATA timestamp announced now does not grant a fresh 15 seconds.
        pending.auto_candles[0].deadline = original;
        let (_, _, stale) = client.api_request_candles_data_async_registered();
        stale.mark_fragment(20_000);
        pending.auto_candles[0].progress = stale;
        assert!(poll_auto_candles(&mut client, &mut pending, &mut dispatcher));
        assert!(pending.auto_candles.is_empty());
    }

    #[test]
    fn downloaded_history_waits_for_local_parser_and_apply_without_redownloading() {
        use crate::state::MarketHistoryTicket;
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        handle_command(&mut client, &mut dispatcher, RuntimeCommand::SubscribeAllTrades(false), &mut pending);
        handle_command(&mut client, &mut dispatcher,
            RuntimeCommand::MarketHistory(MarketHistoryTicket::new("BTCUSDT".into(), 1), EngineMethod::RequestMarketHistory), &mut pending);
        let candle_uid = pending.auto_candles[0].uid;
        let history_uid = pending.market_history[0].uid;
        pending.auto_candles[0].deadline = Instant::now() - Duration::from_secs(600);
        pending.market_history[0].deadline = Instant::now() - Duration::from_secs(600);
        pending.auto_candles[0].progress.mark_downloaded();
        pending.market_history[0].progress.mark_downloaded();
        client.take_send_queues_for_test();
        for _ in 0..4 {
            assert!(!poll_auto_candles(&mut client, &mut pending, &mut dispatcher));
            assert!(!poll_market_history(&mut client, &mut pending, &mut dispatcher));
            schedule_auto_candles_snapshot(&mut client, &mut pending);
            assert_eq!(pending.auto_candles[0].uid, candle_uid);
            assert_eq!(pending.market_history[0].uid, history_uid);
        }
        let (candle_tx, candle_rx) = mpsc::channel();
        let (history_tx, history_rx) = mpsc::channel();
        pending.auto_candles.clear();
        pending.market_history.clear();
        pending.auto_candles_apply.push(PendingAutoCandlesApply {
            uid: candle_uid, summary: Default::default(), rx: candle_rx,
        });
        let ticket = MarketHistoryTicket::chart("BTCUSDT".into(), 1, true);
        pending.market_history_apply.push(PendingMarketHistoryApply {
            heatmap_rows: Some(0),
            ticket: ticket.clone(), rx: history_rx,
        });
        for _ in 0..4 {
            assert!(!poll_auto_candles(&mut client, &mut pending, &mut dispatcher));
            assert!(!poll_market_history(&mut client, &mut pending, &mut dispatcher));
            schedule_auto_candles_snapshot(&mut client, &mut pending);
            assert!(pending.auto_candles.is_empty());
            assert_eq!(pending.auto_candles_apply.len(), 1);
            assert_eq!(pending.market_history_apply.len(), 1);
        }
        candle_tx.send(()).unwrap();
        assert_eq!(ticket.heatmap_rows(), None);
        history_tx.send(Ok(Default::default())).unwrap();
        assert!(poll_auto_candles(&mut client, &mut pending, &mut dispatcher));
        assert!(poll_market_history(&mut client, &mut pending, &mut dispatcher));
        assert_eq!(ticket.heatmap_rows(), Some(0));
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(sliced.is_empty() && high.is_empty() && low.is_empty());
    }

    #[test]
    fn auto_candles_refusal_waits_for_existing_progress_deadline_before_retry() {
        use crate::commands::engine_api::{EngineMethod, EngineResponse};

        for partial_first in [false, true] {
            let mut client = ready_client();
            let mut dispatcher = crate::events::EventDispatcher::new();
            let mut pending = RuntimePending::default();
            handle_command(&mut client, &mut dispatcher, RuntimeCommand::SubscribeAllTrades(false), &mut pending);
            let uid = pending.auto_candles[0].uid;
            let mut response = EngineResponse {
                ver: 1,
                request_uid: uid,
                method: EngineMethod::RequestCandlesData,
                success: true,
                error_code: 0,
                error_msg: String::new(),
                data: vec![0, 0, 2, 0, 1],
            };
            if partial_first {
                // Only new chunks extend the original idle deadline, even if a refusal follows.
                let old_deadline = Instant::now() + Duration::from_secs(1);
                pending.auto_candles[0].deadline = old_deadline;
                assert!(Client::handle_candles_chunk_in_pending(
                    &mut client.pending_api, &response, response.data.clone().into(),
                ));
                assert!(!poll_auto_candles(&mut client, &mut pending, &mut dispatcher));
                assert!(pending.auto_candles[0].deadline > old_deadline);
                let deadline = pending.auto_candles[0].deadline;
                assert!(Client::handle_candles_chunk_in_pending(
                    &mut client.pending_api, &response, response.data.clone().into(),
                ));
                assert!(!poll_auto_candles(&mut client, &mut pending, &mut dispatcher));
                assert_eq!(pending.auto_candles[0].deadline, deadline);
            }
            let deadline = pending.auto_candles[0].deadline;
            response.success = false;
            response.error_code = 503;
            response.error_msg = "MoonProto response queue is full".into();
            assert!(Client::handle_candles_chunk_in_pending(
                &mut client.pending_api, &response, Vec::new().into(),
            ));
            assert!(!client.pending_api.pending_candles.contains_key(&uid));
            assert!(poll_auto_candles(&mut client, &mut pending, &mut dispatcher));
            assert!(matches!(dispatcher.take_queued_events().as_slice(), [
                crate::events::Event::CandlesSnapshot(crate::state::CandlesSnapshotEvent::Failed {
                    request_uid: Some(id), error,
                })
            ] if *id == uid && error.contains("503") && error.contains(&response.error_msg)));
            assert_eq!(pending.candles_retry.as_ref().unwrap().at, deadline);
            schedule_auto_candles_snapshot(&mut client, &mut pending);
            assert!(pending.auto_candles.is_empty());
            pending.candles_retry.as_mut().unwrap().at = Instant::now();
            request_auto_candles_if_due(&mut client, &mut pending);
            assert_eq!(pending.auto_candles.len(), 1);
            assert_ne!(pending.auto_candles[0].uid, uid);
        }
    }

    #[test]
    fn auto_candles_backoff_does_not_extend_network_idle_or_leak_to_a_new_scope() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        handle_command(&mut client, &mut dispatcher, RuntimeCommand::SubscribeAllTrades(false), &mut pending);
        for seconds in [15, 30, 60, 120, 120] {
            let deadline = Instant::now();
            let uid = pending.auto_candles[0].uid;
            pending.auto_candles[0].deadline = deadline;
            assert!(poll_auto_candles(&mut client, &mut pending, &mut dispatcher));
            assert!(!client.pending_api.pending_candles.contains_key(&uid));
            assert_eq!(pending.candles_retry.as_ref().unwrap().at, deadline + Duration::from_secs(seconds - 15));
            if seconds > 15 {
                request_auto_candles_if_due(&mut client, &mut pending);
                assert!(pending.auto_candles.is_empty());
            }
            pending.candles_retry.as_mut().unwrap().at = Instant::now();
            client.testing_set_domain_ready(false);
            request_auto_candles_if_due(&mut client, &mut pending);
            assert!(pending.auto_candles.is_empty());
            client.testing_set_domain_ready(true);
            request_auto_candles_if_due(&mut client, &mut pending);
            assert_eq!(pending.auto_candles.len(), 1);
            assert_ne!(pending.auto_candles[0].uid, uid);
        }
        handle_command(&mut client, &mut dispatcher, RuntimeCommand::SubscribeTradesFor {
            want_mm: false, markets: vec!["BTCUSDT".into()],
        }, &mut pending);
        assert!(pending.candles_retry.is_none());
        assert_eq!(pending.auto_candles.len(), 1);
    }

    #[test]
    fn auto_candles_closed_request_is_cancelled_with_subscription() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        handle_command(&mut client, &mut dispatcher, RuntimeCommand::SubscribeAllTrades(false), &mut pending);
        let uid = pending.auto_candles[0].uid;
        client.pending_api.pending_candles.remove(&uid);
        handle_command(&mut client, &mut dispatcher, RuntimeCommand::UnsubscribeAllTrades, &mut pending);
        assert!(!pending.auto_candles_requested);
        assert!(pending.auto_candles.is_empty());
        assert!(!poll_auto_candles(&mut client, &mut pending, &mut dispatcher));
        schedule_auto_candles_snapshot(&mut client, &mut pending);
        assert!(pending.auto_candles.is_empty());
    }

    #[test]
    fn auto_candles_scope_change_drops_old_chunk_collector() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();

        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::SubscribeAllTrades(false),
            &mut pending,
        );
        let old_uid = pending.auto_candles[0].uid;
        assert!(client.pending_api.pending_candles.contains_key(&old_uid));

        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::SubscribeTradesFor {
                want_mm: false,
                markets: vec!["BTCUSDT".to_string()],
            },
            &mut pending,
        );

        assert!(!client.pending_api.pending_candles.contains_key(&old_uid));
        assert!(pending.auto_candles_requested);
        assert_eq!(pending.auto_candles.len(), 1);
        let new_uid = pending.auto_candles[0].uid;
        assert!(client.pending_api.pending_candles.contains_key(&new_uid));
    }

    fn strategy_test_list(count: u64) -> Vec<StrategySnapshot> {
        (1..=count)
            .map(|strategy_id| {
                let mut fields = StrategyFields::new();
                fields.insert(
                    "Comment",
                    FieldValue::String(format!("Strategy {strategy_id}")),
                );
                StrategySnapshot {
                    strategy_id,
                    strategy_ver: 1,
                    last_date: 1234,
                    checked: false,
                    kind: 1,
                    path: "Local".into(),
                    fields,
                }
            })
            .collect()
    }

    fn apply_strategy_test_list(
        dispatcher: &mut crate::events::EventDispatcher,
        strategies: &[StrategySnapshot],
    ) {
        apply_comment_strategy_schema(dispatcher);
        let payload = crate::commands::strat::build_snapshot_from_strategies(
            1,
            42,
            true,
            dispatcher.strats().strategy_schema().unwrap(),
            strategies,
        );
        dispatcher.dispatch_into(Command::Strat, &payload, 0, &mut Vec::new());
    }

    #[test]
    fn literal_slash_and_nested_folders_survive_full_sync_and_independent_deletion() {
        let mut client = ready_client();
        let mut sender = crate::events::EventDispatcher::new();
        let mut receiver = crate::events::EventDispatcher::new();
        let mut rows = strategy_test_list(1);
        let literal = crate::join_strategy_path(["A/B"]).unwrap();
        let empty = crate::join_strategy_path(["EMA / ORGANIC", "A\"B"]).unwrap();
        rows[0].path = literal.clone().into();
        apply_strategy_test_list(&mut sender, &rows);
        apply_comment_strategy_schema(&mut receiver);
        let mut pending = RuntimePending::default();
        for other in ["Other", "Renamed"] {
            let paths = vec![literal.clone(), "A/B".into(), empty.clone(), other.into()];
            crate::validate_strategy_folder_paths(paths.iter().map(String::as_str)).unwrap();
            handle_command(&mut client, &mut sender, RuntimeCommand::StrategyFolders {
                strategies: None, paths,
            }, &mut pending);
            let (packets, _, _) = client.take_send_queues_for_test();
            assert_eq!(packets.len(), 1);
            receiver.dispatch_into(Command::Strat, &packets[0].data, 0, &mut Vec::new());
            sender.dispatch_into(Command::Strat, &packets[0].data, 0, &mut Vec::new());
            let tree = receiver.strats();
            assert_eq!(tree.folder_paths().count(), 6);
            for path in [literal.as_str(), "A", "A/B", r#""EMA / ORGANIC""#, &empty, other] {
                assert!(tree.has_folder(path), "{path}");
            }
            assert_eq!(tree.snapshot(1).unwrap().path.as_ref(), literal);
        }

        for path in ["A", empty.as_str()] {
            let delete = crate::commands::strat::build_delete(123, 0, path);
            receiver.dispatch_into(Command::Strat, &delete, 0, &mut Vec::new());
            assert!(!receiver.strats().has_folder(path));
        }
        let tree = receiver.strats();
        assert!(!tree.has_folder("A/B"));
        assert!(tree.has_folder(&literal));
        assert!(tree.has_folder(r#""EMA / ORGANIC""#));
        assert_eq!(tree.snapshot(1).unwrap().path.as_ref(), literal);
    }

    #[test]
    fn strategy_folders_full_is_replaceable_and_old_snapshots_cannot_restore_deleted_paths() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut receiver = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let mut saved = Vec::new();
        for paths in [
            vec!["Empty/Nested".into()],
            vec!["Renamed/Child".into()],
            vec![],
        ] {
            handle_command(
                &mut client,
                &mut dispatcher,
                RuntimeCommand::StrategyFolders {
                    strategies: None,
                    paths,
                },
                &mut pending,
            );
            let (sliced, high, low) = client.take_send_queues_for_test();
            assert!(high.is_empty() && low.is_empty());
            assert_eq!(sliced.len(), 1);
            assert!(
                !sliced[0].u_key.is_none(),
                "Full still uses the existing replacement key"
            );
            saved.push(sliced[0].data.clone());
        }
        for payload in saved.iter().rev() {
            receiver.dispatch_into(Command::Strat, payload, 0, &mut Vec::new());
        }
        assert_eq!(receiver.strats().folder_paths().count(), 0);
        assert!(receiver.strats().folders_last_modified() > 0);
        let latest = saved.last().unwrap();
        dispatcher.dispatch_into(Command::Strat, latest, 0, &mut Vec::new());
        assert_eq!(dispatcher.strats().folder_paths().count(), 0);

        // Reconnect/request replies retain the newest complete empty tree, not a deletion event.
        let reply = dispatcher.local_strategy_snapshot_reply().unwrap();
        assert!(reply.full);
        assert_eq!(
            reply.folders_last_modified,
            receiver.strats().folders_last_modified()
        );
        assert!(
            crate::commands::strategy_serializer::parse_strategy_batch(&reply.data)
                .unwrap()
                .paths
                .is_empty()
        );
    }

    #[test]
    fn strategy_folder_rename_applies_paths_after_rows_and_parameter_edits_remain_diffs() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut receiver = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let mut rows = strategy_test_list(3);
        apply_strategy_test_list(&mut dispatcher, &rows);
        apply_strategy_test_list(&mut receiver, &rows);
        for row in &mut rows {
            row.path = "Renamed".into();
            row.last_date += 1;
        }
        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::StrategyFolders {
                strategies: Some(rows.clone()),
                paths: vec!["Renamed".into(), "Empty/Child".into()],
            },
            &mut pending,
        );
        let (sliced, _, _) = client.take_send_queues_for_test();
        assert_eq!(sliced.len(), 1);
        let crate::commands::strat::StratCommand::Snapshot(full) =
            crate::commands::strat::StratCommand::parse(&sliced[0].data).unwrap()
        else {
            panic!("Full");
        };
        assert!(full.full);
        assert_eq!(
            full.server_epoch, 42,
            "a rename does not change linear strategy order"
        );
        receiver.dispatch_into(Command::Strat, &sliced[0].data, 0, &mut Vec::new());
        dispatcher.dispatch_into(Command::Strat, &sliced[0].data, 0, &mut Vec::new());
        let mut paths: Vec<_> = receiver.strats().folder_paths().collect();
        paths.sort_unstable();
        assert_eq!(paths, ["Empty", "Empty/Child", "Renamed"]);
        assert!(receiver
            .strats()
            .snapshots()
            .all(|s| s.path.as_ref() == "Renamed"));
        let date = dispatcher.strats().folders_last_modified();

        rows[0].last_date += 1;
        rows[0]
            .fields
            .insert("Comment", FieldValue::String("parameters only".into()));
        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::StrategySnapshotBatch(rows, false),
            &mut pending,
        );
        let (sliced, _, _) = client.take_send_queues_for_test();
        assert_eq!(sliced.len(), 1);
        let crate::commands::strat::StratCommand::Snapshot(diff) =
            crate::commands::strat::StratCommand::parse(&sliced[0].data).unwrap()
        else {
            panic!("diff");
        };
        assert!(!diff.full);
        assert_eq!(diff.folders_last_modified, 0);
        assert_eq!(
            crate::commands::strategy_serializer::parse_strategy_batch(&diff.data)
                .unwrap()
                .strategies
                .len(),
            1
        );
        receiver.dispatch_into(Command::Strat, &sliced[0].data, 0, &mut Vec::new());
        let reply = receiver.local_strategy_snapshot_reply().unwrap();
        let batch =
            crate::commands::strategy_serializer::parse_strategy_batch(&reply.data).unwrap();
        assert!(
            batch.paths.iter().any(|p| p.as_ref() == "Empty/Child"),
            "diff must not poison the Full cache"
        );
        assert_eq!(reply.folders_last_modified, date);

        // Missing occupied folders survive even if a newer tree omits them.
        let empty = crate::commands::strat::build_snapshot(123, 42, 0, true, &[], date + 1, 0);
        receiver.dispatch_into(Command::Strat, &empty, 0, &mut Vec::new());
        assert_eq!(
            receiver.strats().folder_paths().collect::<Vec<_>>(),
            ["Renamed"]
        );
    }

    #[test]
    fn queued_folder_full_keeps_all_paths_and_pending_edits_when_replaced() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let mut rows = strategy_test_list(2);
        apply_strategy_test_list(&mut dispatcher, &rows);
        for paths in [
            vec!["Local".into(), "A".into()],
            vec!["Local".into(), "A".into(), "B".into()],
        ] {
            handle_command(
                &mut client,
                &mut dispatcher,
                RuntimeCommand::StrategyFolders {
                    strategies: None,
                    paths,
                },
                &mut pending,
            );
        }
        rows[0].last_date += 1;
        rows[0]
            .fields
            .insert("Comment", FieldValue::String("pending edit".into()));
        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::StrategySnapshotBatch(rows.clone(), false),
            &mut pending,
        );
        rows.swap(0, 1);
        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::StrategySnapshotBatch(rows, false),
            &mut pending,
        );
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(high.is_empty() && low.is_empty());
        assert_eq!(
            sliced.len(),
            2,
            "one independent diff plus the latest replaceable Full"
        );
        let crate::commands::strat::StratCommand::Snapshot(full) =
            crate::commands::strat::StratCommand::parse(&sliced[1].data).unwrap()
        else {
            panic!("Full");
        };
        assert!(full.full);
        assert!(full.folders_last_modified > 0);
        let batch = crate::commands::strategy_serializer::parse_strategy_batch(&full.data).unwrap();
        assert!(batch.paths.iter().any(|p| p.as_ref() == "A"));
        assert!(batch.paths.iter().any(|p| p.as_ref() == "B"));
        assert_eq!(
            batch
                .strategies
                .iter()
                .map(|s| s.strategy_id)
                .collect::<Vec<_>>(),
            [2, 1]
        );
        assert_eq!(
            batch.strategies[1].fields.get("Comment"),
            Some(&FieldValue::String("pending edit".into()))
        );
    }

    #[test]
    fn legacy_and_malformed_full_cannot_change_versioned_empty_folders() {
        let mut dispatcher = crate::events::EventDispatcher::new();
        let data =
            crate::commands::strategy_serializer::StrategyBatchBuilder::folder_payload(vec![
                "Keep/Nested".into(),
            ]);
        let payload = crate::commands::strat::build_snapshot(1, 1, 0, true, &data, 100, 0);
        dispatcher.dispatch_into(Command::Strat, &payload, 0, &mut Vec::new());
        let mut legacy = crate::commands::strat::build_snapshot(2, 200, 0, true, &[], 0, 0);
        legacy.truncate(legacy.len() - 12);
        dispatcher.dispatch_into(Command::Strat, &legacy, 0, &mut Vec::new());
        let malformed = crate::commands::strat::build_snapshot(3, 300, 0, true, &[0xff], 200, 0);
        dispatcher.dispatch_into(Command::Strat, &malformed, 0, &mut Vec::new());
        assert_eq!(dispatcher.strats().folders_last_modified(), 100);
        assert_eq!(dispatcher.strats().folder_paths().count(), 2);
        assert!(dispatcher
            .strats()
            .folder_paths()
            .any(|p| p == "Keep/Nested"));
    }

    #[test]
    fn strategy_parameter_edit_sends_one_row_out_of_1000_and_keeps_full_reply() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let mut strategies = strategy_test_list(1000);
        strategies[999].last_date = 9000;
        apply_strategy_test_list(&mut dispatcher, &strategies);

        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::StrategySnapshotBatch(strategies.clone(), false),
            &mut pending,
        );
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(
            sliced.is_empty() && high.is_empty() && low.is_empty(),
            "unchanged list must not send"
        );

        strategies[777].last_date += 1;
        strategies[777]
            .fields
            .insert("Comment", FieldValue::String("edited".into()));
        let before = crate::MoonTime::now();
        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::StrategySnapshotBatch(strategies.clone(), false),
            &mut pending,
        );
        let after = crate::MoonTime::now();
        let submitted = dispatcher
            .strats()
            .strategy_edit(778)
            .unwrap()
            .submitted_at();
        assert!(
            submitted >= before && submitted <= after,
            "submitted_at must be UTC, not client uptime"
        );

        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(high.is_empty() && low.is_empty());
        assert_eq!(sliced.len(), 1);
        assert!(sliced[0].u_key.is_none());
        let crate::commands::strat::StratCommand::Snapshot(snapshot) =
            crate::commands::strat::StratCommand::parse(&sliced[0].data).unwrap()
        else {
            panic!("snapshot");
        };
        assert!(!snapshot.full);
        assert_eq!(snapshot.server_epoch, 0);
        assert_eq!(
            snapshot.client_max_last_date, 1235,
            "only transmitted rows contribute to max date"
        );
        let batch =
            crate::commands::strategy_serializer::parse_strategy_batch(&snapshot.data).unwrap();
        assert_eq!(batch.strategies.len(), 1);
        assert_eq!(batch.strategies[0].strategy_id, 778);
        assert_eq!(
            batch.strategies[0].fields.get("Comment"),
            strategies[777].fields.get("Comment")
        );

        let mut events = Vec::new();
        dispatcher.dispatch_into(Command::Strat, &sliced[0].data, 0, &mut events);
        assert!(dispatcher.strats().strategy_edit(778).is_none());
        assert!(events.iter().any(|event| matches!(event,
            crate::events::Event::Strat(crate::state::StratEvent::EditConfirmed { strategy_ids })
                if strategy_ids == &[778])));
        assert_eq!(dispatcher.strats().last_modified(), 42);
        assert_eq!(dispatcher.local_strategy_epoch(), 42);
        assert_eq!(
            dispatcher
                .strats()
                .snapshots()
                .map(|s| s.strategy_id)
                .collect::<Vec<_>>(),
            (1..=1000).collect::<Vec<_>>()
        );

        let reply = dispatcher.local_strategy_snapshot_reply().unwrap();
        assert!(reply.full);
        assert_eq!(reply.server_epoch, 42);
        assert_eq!(reply.client_max_last_date, 9000);
        let full = crate::commands::strategy_serializer::parse_strategy_batch(&reply.data).unwrap();
        assert_eq!(
            full.strategies.len(),
            1000,
            "diff must not replace the Full reply cache"
        );
        assert_eq!(
            full.strategies[777].fields.get("Comment"),
            strategies[777].fields.get("Comment")
        );

        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::StrategySnapshotBatch(strategies, false),
            &mut pending,
        );
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(
            sliced.is_empty() && high.is_empty() && low.is_empty(),
            "confirmed edit must not be resent"
        );
    }

    #[test]
    fn strategy_apply_to_orders_is_one_shot_and_preserves_partial_sends() {
        use crate::commands::strat::{StratCommand, SSF_APPLY_TO_ORDERS};

        for reorder in [false, true] {
            let mut client = ready_client();
            let mut dispatcher = crate::events::EventDispatcher::new();
            let mut pending = RuntimePending::default();
            let mut strategies = strategy_test_list(3);
            apply_strategy_test_list(&mut dispatcher, &strategies);
            strategies[0].last_date += 1;
            strategies[0].fields.insert("Comment", FieldValue::String("edited".into()));
            if reorder {
                strategies.swap(0, 1);
            }
            handle_command(
                &mut client,
                &mut dispatcher,
                RuntimeCommand::StrategySnapshotBatch(strategies.clone(), true),
                &mut pending,
            );
            let (sliced, high, low) = client.take_send_queues_for_test();
            assert!(high.is_empty() && low.is_empty());
            assert_eq!(sliced.len(), 1);
            assert!(sliced[0].u_key.is_none());
            let StratCommand::Snapshot(snapshot) = StratCommand::parse(&sliced[0].data).unwrap() else {
                panic!("snapshot");
            };
            assert_eq!(snapshot.flags, SSF_APPLY_TO_ORDERS);
            assert_eq!(snapshot.full, reorder);
            let batch = crate::commands::strategy_serializer::parse_strategy_batch(&snapshot.data).unwrap();
            assert_eq!(batch.strategies.len(), if reorder { 3 } else { 1 });

            // A server-requested Full contains pending edits, but never replays the action.
            let request = crate::commands::strat::build_snapshot_request(99);
            let context = crate::events::ActiveDispatchContext::from_client(&client);
            let mut actions = Vec::new();
            dispatcher.dispatch_into_active_actions(
                Command::Strat, &request, 0, &mut Vec::new(), &context, &mut actions,
            );
            client.apply_active_actions(actions);
            let (sliced, _, _) = client.take_send_queues_for_test();
            assert_eq!(sliced.len(), 1);
            assert!(!sliced[0].u_key.is_none());
            let StratCommand::Snapshot(automatic) = StratCommand::parse(&sliced[0].data).unwrap() else {
                panic!("snapshot");
            };
            assert!(automatic.full);
            assert_eq!(automatic.flags, 0);

            dispatcher.dispatch_into(Command::Strat, &sliced[0].data, 0, &mut Vec::new());
            assert!(dispatcher.strats().strategy_edit(1).is_none());
            handle_command(
                &mut client,
                &mut dispatcher,
                RuntimeCommand::StrategySnapshotBatch(strategies, true),
                &mut pending,
            );
            assert!(client.take_send_queues_for_test().0.is_empty(), "unchanged confirmed data remains a no-op");
        }
    }

    #[test]
    fn strategy_diffs_and_pending_reorder_survive_reverse_delivery() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut receiver = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let mut strategies = strategy_test_list(3);
        apply_strategy_test_list(&mut dispatcher, &strategies);
        apply_strategy_test_list(&mut receiver, &strategies);

        for index in 0..2 {
            strategies[index].last_date += 1;
            strategies[index]
                .fields
                .insert("Comment", FieldValue::String(format!("edited {index}")));
            handle_command(
                &mut client,
                &mut dispatcher,
                RuntimeCommand::StrategySnapshotBatch(strategies.clone(), false),
                &mut pending,
            );
        }
        strategies.swap(0, 1);
        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::StrategySnapshotBatch(strategies.clone(), false),
            &mut pending,
        );

        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(high.is_empty() && low.is_empty());
        assert_eq!(
            sliced.len(),
            3,
            "independent partials must survive the Full enqueue"
        );
        for (index, item) in sliced.iter().enumerate() {
            let crate::commands::strat::StratCommand::Snapshot(snapshot) =
                crate::commands::strat::StratCommand::parse(&item.data).unwrap()
            else {
                panic!("snapshot");
            };
            let batch =
                crate::commands::strategy_serializer::parse_strategy_batch(&snapshot.data).unwrap();
            let expected: &[u64] = match index {
                0 => &[1],
                1 => &[1, 2],
                _ => &[2, 1, 3],
            };
            assert_eq!(
                batch
                    .strategies
                    .iter()
                    .map(|s| s.strategy_id)
                    .collect::<Vec<_>>(),
                expected
            );
            assert_eq!(snapshot.full, index == 2);
            assert_eq!(item.u_key.is_none(), index != 2);
        }
        for item in sliced.iter().rev() {
            receiver.dispatch_into(Command::Strat, &item.data, 0, &mut Vec::new());
            dispatcher.dispatch_into(Command::Strat, &item.data, 0, &mut Vec::new());
        }
        for state in [&receiver, &dispatcher] {
            assert_eq!(
                state
                    .strats()
                    .snapshots()
                    .map(|s| s.strategy_id)
                    .collect::<Vec<_>>(),
                [2, 1, 3]
            );
            assert_eq!(
                state.strats().last_modified(),
                dispatcher.local_strategy_epoch()
            );
            for strategy in &strategies {
                let actual = state.strats().snapshot(strategy.strategy_id).unwrap();
                assert_eq!(actual.last_date, strategy.last_date);
                assert_eq!(actual.fields.get("Comment"), strategy.fields.get("Comment"));
                assert!(state.strats().strategy_edit(strategy.strategy_id).is_none());
            }
        }
    }

    #[test]
    fn strategy_obsolete_draft_does_not_send_stale_rows() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let mut strategies = strategy_test_list(2);
        apply_strategy_test_list(&mut dispatcher, &strategies);
        strategies[0].last_date -= 1;
        strategies[0]
            .fields
            .insert("Comment", FieldValue::String("stale".into()));
        handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::StrategySnapshotBatch(strategies, false),
            &mut pending,
        );
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(sliced.is_empty() && high.is_empty() && low.is_empty());
        assert!(dispatcher
            .take_queued_events()
            .iter()
            .any(|event| matches!(event,
            crate::events::Event::Strat(crate::state::StratEvent::EditSuperseded { strategy_ids })
                if strategy_ids == &[1])));
        let reply = dispatcher.local_strategy_snapshot_reply().unwrap();
        let full = crate::commands::strategy_serializer::parse_strategy_batch(&reply.data).unwrap();
        assert_eq!(full.strategies[0].last_date, 1234);
        assert_eq!(
            full.strategies[0].fields.get("Comment"),
            Some(&FieldValue::String("Strategy 1".into()))
        );
    }

    #[test]
    fn post_connect_strategy_sync_advances_local_epoch_before_snapshot_send() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        apply_comment_strategy_schema(&mut dispatcher);
        dispatcher.set_local_strategy_epoch(41);

        let mut fields = StrategyFields::new();
        fields.insert("Comment", FieldValue::String("edited".to_string()));
        let strategy = StrategySnapshot {
            strategy_id: 0x5157,
            strategy_ver: 3,
            last_date: 1234,
            checked: true,
            kind: 1,
            path: "Local".into(),
            fields,
        };

        assert!(handle_command(
            &mut client,
            &mut dispatcher,
            RuntimeCommand::StrategySnapshotBatch(vec![strategy.clone()], false),
            &mut pending,
        ));
        assert!(dispatcher.local_strategy_epoch() > 1_000_000_000_000);

        let (sliced, high, low) = client.take_send_queues_for_test();
        let item = sliced
            .into_iter()
            .chain(high)
            .chain(low)
            .find(|item| item.cmd == Command::Strat.to_byte())
            .expect("strategy snapshot command must be queued");
        let crate::commands::strat::StratCommand::Snapshot(snapshot) =
            crate::commands::strat::StratCommand::parse(&item.data)
                .expect("queued strategy snapshot must parse")
        else {
            panic!("expected TStratSnapshot");
        };
        assert_eq!(snapshot.server_epoch, dispatcher.local_strategy_epoch());
        assert!(
            snapshot.full,
            "a changed list carries order in Full row sequence"
        );
        assert_eq!(snapshot.client_max_last_date, strategy.last_date);
        let batch = crate::commands::strategy_serializer::parse_strategy_batch(&snapshot.data)
            .expect("strategy snapshot payload must parse");
        assert_eq!(batch.strategies.len(), 1);
        assert_eq!(batch.strategies[0].strategy_id, strategy.strategy_id);
        assert!(
            dispatcher.strats().snapshot(strategy.strategy_id).is_none(),
            "submitting a local edit must not manufacture core-confirmed state"
        );
        assert_eq!(
            dispatcher
                .strats()
                .strategy_edit(strategy.strategy_id)
                .unwrap()
                .desired()
                .strategy_ver,
            strategy.strategy_ver
        );
        assert!(dispatcher.take_queued_events().iter().any(|event| matches!(
            event,
            crate::events::Event::Strat(crate::state::StratEvent::EditSubmitted {
                strategy_ids
            }) if strategy_ids == &[strategy.strategy_id]
        )));
    }

    #[test]
    fn startup_defers_strategy_sync_until_schema_gate_is_ready() {
        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();

        let mut fields = StrategyFields::new();
        fields.insert("Comment", FieldValue::String("early edit".to_string()));
        let strategy = StrategySnapshot {
            strategy_id: 0xE4E4,
            strategy_ver: 1,
            last_date: 77,
            checked: true,
            kind: 1,
            path: "Local".into(),
            fields,
        };

        let (tx, rx) = runtime_channel();
        tx.send(RuntimeCommand::StrategySnapshotBatch(
            vec![strategy.clone()],
            false,
        ))
        .unwrap();

        let mut deferred = VecDeque::new();
        let (stop, changed) = drain_commands_during_startup(&rx, &mut deferred);
        assert!(!stop);
        assert!(!changed);
        assert_eq!(deferred.len(), 1);
        assert!(client.take_send_queues_for_test().0.is_empty());

        apply_comment_strategy_schema(&mut dispatcher);
        let (stop, changed) = drain_deferred_and_live_commands(
            &mut client,
            &mut dispatcher,
            &rx,
            &mut pending,
            &mut deferred,
        );
        assert!(!stop);
        assert!(changed);
        assert!(deferred.is_empty());

        let (sliced, high, low) = client.take_send_queues_for_test();
        let item = sliced
            .into_iter()
            .chain(high)
            .chain(low)
            .find(|item| item.cmd == Command::Strat.to_byte())
            .expect("deferred strategy sync must be sent after schema is available");
        let crate::commands::strat::StratCommand::Snapshot(snapshot) =
            crate::commands::strat::StratCommand::parse(&item.data)
                .expect("queued strategy snapshot must parse")
        else {
            panic!("expected TStratSnapshot");
        };
        let batch = crate::commands::strategy_serializer::parse_strategy_batch(&snapshot.data)
            .expect("deferred strategy snapshot payload must parse");
        assert_eq!(batch.strategies.len(), 1);
        assert_eq!(batch.strategies[0].strategy_id, strategy.strategy_id);
    }

    #[test]
    fn startup_defers_unsubscribe_then_sends_it_after_init() {
        let mut client = Client::new(dummy_cfg());
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let (tx, rx) = runtime_channel();
        tx.send(RuntimeCommand::UnsubscribeAllTrades).unwrap();

        let mut deferred = VecDeque::new();
        let (stop, changed) = drain_commands_during_startup(&rx, &mut deferred);
        assert!(!stop);
        assert!(!changed);
        assert_eq!(deferred.len(), 1);
        assert!(client.take_send_queues_for_test().0.is_empty());

        client.testing_set_domain_ready(true);
        let (stop, changed) = drain_deferred_and_live_commands(
            &mut client,
            &mut dispatcher,
            &rx,
            &mut pending,
            &mut deferred,
        );
        assert!(!stop);
        assert!(!changed);
        assert!(deferred.is_empty());

        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(high.is_empty() && low.is_empty());
        assert_eq!(sliced.len(), 1);
        assert_eq!(
            sliced[0].data.get(11).copied(),
            Some(crate::commands::engine_api::EngineMethod::UnsubscribeAllTrades.to_byte())
        );
    }

    #[test]
    fn problems_intents_defer_until_ready_and_use_encrypted_high_without_local_clear() {
        let mut client = Client::new(dummy_cfg());
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let (tx, rx) = runtime_channel();
        for cmd in [
            UiRuntimeCommand::ProblemsClear,
            UiRuntimeCommand::ProblemsTest("firetest".into()),
        ] {
            tx.send(RuntimeCommand::Ui(cmd)).unwrap();
        }
        let mut deferred = VecDeque::new();
        drain_commands_during_startup(&rx, &mut deferred);
        assert_eq!(deferred.len(), 2);
        let queues = client.take_send_queues_for_test();
        assert!(queues.0.is_empty() && queues.1.is_empty() && queues.2.is_empty());

        client.testing_set_domain_ready(true);
        let (_, changed) = drain_deferred_and_live_commands(
            &mut client,
            &mut dispatcher,
            &rx,
            &mut pending,
            &mut deferred,
        );
        assert!(!changed, "only inbound state may confirm a clear");
        assert!(!dispatcher.settings.problems.snapshot_received());
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(sliced.is_empty() && low.is_empty());
        assert_eq!(high.len(), 2);
        assert!(high
            .iter()
            .all(|item| item.encrypted && item.cmd == Command::UI.to_byte()));
        assert_eq!(high[0].data[0], 34);
        assert_eq!(high[0].data.len(), 11);
        assert_eq!(high[1].data[0], 35);
        assert_eq!(&high[1].data[11..], b"\x08\x00firetest");
        assert!(
            matches!(crate::commands::ui::UICommand::parse(&high[1].data),
            Some(crate::commands::ui::UICommand::ProblemsTest(text)) if text == "firetest")
        );
    }

    #[test]
    fn telegram_intents_defer_and_reach_encrypted_high_without_changing_auth_state() {
        use crate::commands::ui::TelegramAction;
        use crate::state::TelegramLoginMode;
        let mut client = Client::new(dummy_cfg());
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let (tx, rx) = runtime_channel();
        for action in [
            TelegramAction::Refresh,
            TelegramAction::SetLoginMode(TelegramLoginMode::Qr),
            TelegramAction::SetPassword("test-password".into()),
            TelegramAction::Logout,
        ] {
            tx.send(RuntimeCommand::Ui(UiRuntimeCommand::Telegram(action))).unwrap();
        }
        let mut deferred = VecDeque::new();
        drain_commands_during_startup(&rx, &mut deferred);
        assert_eq!(deferred.len(), 4);
        let queues = client.take_send_queues_for_test();
        assert!(queues.0.is_empty() && queues.1.is_empty() && queues.2.is_empty());
        client.testing_set_domain_ready(true);
        let (_, changed) = drain_deferred_and_live_commands(
            &mut client, &mut dispatcher, &rx, &mut pending, &mut deferred,
        );
        assert!(!changed);
        assert!(dispatcher.settings.telegram.is_none());
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(sliced.is_empty() && low.is_empty());
        assert_eq!(high.iter().map(|item| item.data[0]).collect::<Vec<_>>(), [37, 40, 43, 48]);
        assert!(high.iter().all(|item| item.encrypted && item.cmd == Command::UI.to_byte()));
        assert!(deferred.is_empty());
    }

    fn queued_public_client() -> (MoonClient, RuntimeReceiver) {
        let (tx, rx) = runtime_channel();
        let public = MoonClient {
            tx,
            server_time_delta_ms: Default::default(),
            shutdown: Default::default(),
            event_queue: None,
            snapshot: Default::default(),
            startup_status: Default::default(),
            err_emu_diagnostics: Default::default(),
            protocol_metrics: Default::default(),
            subscription_registry: Default::default(),
            join: Default::default(),
            lifecycle_join: Default::default(),
        };
        (public, rx)
    }

    #[test]
    fn market_stats_retry_preserves_both_public_uids_through_dispatch() {
        let (public, rx) = queued_public_client();
        let first = public.markets().refresh_stats().unwrap();
        let mut deferred = VecDeque::new();
        drain_commands_during_startup(&rx, &mut deferred);
        let retry = public.markets().refresh_stats().unwrap();
        assert_ne!(first, retry);

        let mut client = ready_client();
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        drain_deferred_and_live_commands(&mut client, &mut dispatcher, &rx, &mut pending, &mut deferred);
        let (sent, _, _) = client.take_send_queues_for_test();
        assert_eq!(sent.len(), 2);
        for (item, uid) in sent.iter().zip([first, retry]) {
            assert_eq!(item.cmd, Command::API.to_byte());
            assert_eq!(engine_request_method(&item.data), Some(EngineMethod::GetMarketsStats));
            assert_eq!(engine_request_uid(&item.data), Some(uid));
        }
    }

    #[test]
    fn public_service_edits_preserve_credentials_and_independent_requests_through_startup() {
        use crate::state::{WatchDogEdit, WatchDogSettings};
        use serde_json::json;

        let (public, rx) = queued_public_client();
        let mut settings = WatchDogSettings {
            entries: vec![WatchDogEdit { id: "core-id".into(), ..Default::default() }],
            ..Default::default()
        };
        for price in [f64::NAN, f64::INFINITY, -1.0] {
            settings.entries[0].price = price;
            assert!(public.watchdogs().apply(&settings).is_err());
        }
        settings.entries[0].price = 0.0;
        settings.entries[0].time = -1;
        assert!(public.watchdogs().apply(&settings).is_err());
        assert!(rx.try_recv().is_err(), "invalid values must never reach the core");
        settings.entries[0].time = 30;
        let mut edit = json!(&settings);
        edit["action"] = json!("apply");
        let expected = [
            (public.watchdogs().refresh().unwrap(), 59, json!({"action":"get"})),
            (public.watchdogs().apply(&settings).unwrap(), 59, edit),
            (public.watchdogs().remove("core-id").unwrap(), 59, json!({"action":"remove","id":"core-id"})),
            (public.watchdogs().cancel_buys().unwrap(), 59, json!({"action":"cancel"})),
            (public.telegram().set_outgoing_bot(true, None).unwrap(), 60, json!({"action":"apply","own_bot":true})),
            (public.telegram().set_outgoing_bot(false, Some("")).unwrap(), 60,
                json!({"action":"apply","own_bot":false,"token":""})),
            (public.telegram().set_bot_name("Desk_1*").unwrap(), 60, json!({"action":"set_bot_name","bot_name":"Desk_1*"})),
            (public.telegram().set_bot_name("").unwrap(), 60, json!({"action":"set_bot_name","bot_name":""})),
            (public.telegram().generate_channel_pin().unwrap(), 60, json!({"action":"pin"})),
            (public.telegram().reset_channel().unwrap(), 60, json!({"action":"reset_channel"})),
        ];
        let mut client = Client::new(dummy_cfg());
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let mut deferred = VecDeque::new();
        drain_commands_during_startup(&rx, &mut deferred);
        assert_eq!(deferred.len(), expected.len());
        assert!(client.take_send_queues_for_test().0.is_empty());
        client.testing_set_domain_ready(true);
        let (_, changed) = drain_deferred_and_live_commands(
            &mut client, &mut dispatcher, &rx, &mut pending, &mut deferred,
        );
        assert!(!changed, "enqueue must not pretend the core has applied the edit");
        assert!(dispatcher.settings.telegram.is_none() && dispatcher.settings.watchdogs.is_none());
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(high.is_empty() && low.is_empty());
        assert_eq!(sliced.len(), expected.len(), "mutations must not coalesce");
        for (item, (uid, id, value)) in sliced.iter().zip(expected) {
            assert!(item.encrypted);
            assert_eq!(item.cmd, Command::UI.to_byte());
            assert_eq!(item.data[0], id);
            assert_eq!(u64::from_le_bytes(item.data[3..11].try_into().unwrap()), uid);
            assert_eq!(u32::from_le_bytes(item.data[11..15].try_into().unwrap()) as usize, item.data.len() - 15);
            let actual: serde_json::Value = serde_json::from_slice(&item.data[15..]).unwrap();
            assert_eq!(actual, value);
            if actual["action"] == "apply" && id == 59 {
                assert!(actual["entries"][0].get("api_key").is_none());
                assert!(actual["entries"][0].get("api_secret").is_none());
            }
        }
        drain_deferred_and_live_commands(&mut client, &mut dispatcher, &rx, &mut pending, &mut deferred);
        assert!(client.take_send_queues_for_test().0.is_empty(), "intents are sent once");
    }

    #[test]
    fn transfer_assets_batch_emits_completion_after_all_kinds_finish() {
        let mut pending = RuntimePending::default();
        pending
            .transfer_assets_batches
            .push(PendingTransferAssetsBatch {
                id: 7,
                remaining: 3,
                updated: 0,
                failed: 0,
            });
        let mut dispatcher = crate::events::EventDispatcher::new();

        finish_transfer_assets_batch_item(&mut pending, &mut dispatcher, Some(7), true);
        assert!(dispatcher.take_queued_events().is_empty());
        finish_transfer_assets_batch_item(&mut pending, &mut dispatcher, Some(7), false);
        assert!(dispatcher.take_queued_events().is_empty());
        finish_transfer_assets_batch_item(&mut pending, &mut dispatcher, Some(7), true);

        assert!(matches!(
            dispatcher.take_queued_events().as_slice(),
            [crate::events::Event::TransferAssets(
                crate::state::TransferAssetsEvent::RefreshCompleted {
                    request_id: 7,
                    requested: 3,
                    updated: 2,
                    failed: 1,
                    ..
                }
            )]
        ));
        assert!(pending.transfer_assets_batches.is_empty());
    }

    #[test]
    fn transfer_assets_refresh_burst_queues_one_batch_per_interval() {
        let mut client = ready_client();
        let mut pending = RuntimePending::default();
        let now = Instant::now();

        assert!(schedule_transfer_assets_refresh_at(
            &mut client,
            &mut pending,
            now
        ));
        for _ in 1..24 {
            assert!(!schedule_transfer_assets_refresh_at(
                &mut client,
                &mut pending,
                now
            ));
        }

        assert_eq!(pending.transfer_assets_batches.len(), 1);
        assert_eq!(pending.transfer_assets.len(), ExchangeKind::ALL.len());
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert_eq!(
            sliced.len() + high.len() + low.len(),
            ExchangeKind::ALL.len()
        );

        assert!(!schedule_transfer_assets_refresh_at(
            &mut client,
            &mut pending,
            now + TRANSFER_ASSETS_REFRESH_INTERVAL - Duration::from_millis(1)
        ));
        assert!(schedule_transfer_assets_refresh_at(
            &mut client,
            &mut pending,
            now + TRANSFER_ASSETS_REFRESH_INTERVAL
        ));
        assert_eq!(pending.transfer_assets_batches.len(), 2);
        assert_eq!(pending.transfer_assets.len(), ExchangeKind::ALL.len() * 2);
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert_eq!(
            sliced.len() + high.len() + low.len(),
            ExchangeKind::ALL.len()
        );
    }

    #[test]
    fn silent_balance_checks_publish_and_reconnect_requires_new_confirmation() {
        let mut client = ready_client();
        client.authorized = true;
        client.auth_status = AuthStatus::AuthDone;
        client.need_connect = false;
        client.server_token = 1;
        client.peer_app_token = 1;
        let mut d = crate::events::EventDispatcher::new();
        let published = RwLock::new(None);
        let tick = |client: &mut Client, d: &mut crate::events::EventDispatcher, check: Option<(u16, u64)>| {
            if let Some((epoch, hash)) = check {
                let mut packet = crate::commands::balance::build_balance_digest(epoch.into(), epoch, hash);
                packet.truncate(21); // No session-profit extension.
                ProtocolCore { client }.client_new_data(
                    Command::Balance.to_byte(), packet, false, false, 1, &mut RunMode::new(d),
                );
            }
            assert!(take_queued_events_and_publish_snapshot(client, d, &published, false).is_empty());
            published.read().clone().unwrap()
        };

        let good = tick(&mut client, &mut d, Some((1, 0)));
        let at = good.balances().last_confirmed_at.unwrap();
        let bad = tick(&mut client, &mut d, Some((2, 1)));
        assert_eq!(bad.revision(), good.revision() + 1);
        assert_eq!(bad.balances().last_confirmed_at, Some(at));
        assert!(bad.balances().repair_pending);
        assert_eq!(tick(&mut client, &mut d, Some((2, 0))).revision(), bad.revision());
        assert_eq!(tick(&mut client, &mut d, Some((3, 1))).revision(), bad.revision());

        // A soft reconnect can keep the authorization bit, token, balances and epoch.
        client.auth_status = AuthStatus::Offline;
        let offline = tick(&mut client, &mut d, None);
        assert_eq!(offline.balances().last_confirmed_at, None);
        assert!(!offline.balances().repair_pending);
        client.auth_status = AuthStatus::AuthDone;
        assert_eq!(tick(&mut client, &mut d, Some((3, 0))).revision(), offline.revision());
        let verified = tick(&mut client, &mut d, Some((4, 0)));
        assert!(verified.balances().last_confirmed_at.is_some());
        assert_eq!(verified.revision(), offline.revision() + 1);
        assert_eq!(tick(&mut client, &mut d, Some((5, 0))).revision(), verified.revision() + 1);
        client.authorized = false;
        assert_eq!(tick(&mut client, &mut d, None).balances().last_confirmed_at, None);
    }

    #[test]
    fn runtime_rebuild_invalidates_only_the_new_view_of_the_retained_balance() {
        let mut dispatcher = crate::events::EventDispatcher::new();
        dispatcher.balances.global.btc_balance_full = 123.;
        dispatcher.balances.confirm();
        dispatcher.balances.repair_pending = true;
        let mut last = MoonClientSnapshot::new(1, Arc::new(dispatcher.snapshot()));
        let held = last.state_arc();
        last.invalidate_balance_confirmation();
        assert_eq!(last.revision(), 2);
        assert_eq!(last.balances().global().btc_balance_full, 123.);
        assert_eq!(last.balances().last_confirmed_at, None);
        assert!(!last.balances().repair_pending);
        assert!(held.balances().last_confirmed_at.is_some());
        assert!(held.balances().repair_pending);
    }

    #[test]
    fn published_snapshots_have_monotonic_revisions() {
        let dispatcher = crate::events::EventDispatcher::new();
        let snapshot = RwLock::new(None);

        publish_snapshot(&dispatcher, &snapshot);
        let first = snapshot.read().clone().expect("first snapshot");
        assert_eq!(first.revision(), 1);

        publish_snapshot(&dispatcher, &snapshot);
        let second = snapshot.read().clone().expect("second snapshot");
        assert_eq!(second.revision(), 2);
        assert_eq!(second.orders().len(), first.orders().len());
    }

    #[test]
    fn runtime_tail_publishes_once_before_releasing_events() {
        let client = Client::new(dummy_cfg());
        for changed in [false, true] {
            for has_events in [false, true] {
                let mut dispatcher = crate::events::EventDispatcher::new();
                let snapshot = RwLock::new(None);
                publish_snapshot(&dispatcher, &snapshot);
                if has_events {
                    dispatcher.queue_events([
                        crate::Event::Order(crate::state::OrderEvent::CorridorChanged(1)),
                        crate::Event::Order(crate::state::OrderEvent::CorridorChanged(2)),
                    ]);
                }
                let events = take_queued_events_and_publish_snapshot(&client, &mut dispatcher, &snapshot, changed);
                assert_eq!(snapshot.read().as_ref().unwrap().revision(), 1 + u64::from(changed || has_events));
                if has_events {
                    assert!(matches!(events.as_slice(), [
                        crate::Event::Order(crate::state::OrderEvent::CorridorChanged(1)),
                        crate::Event::Order(crate::state::OrderEvent::CorridorChanged(2)),
                    ]));
                } else {
                    assert!(events.is_empty());
                }
                assert!(dispatcher.take_queued_events().is_empty());
            }
        }
    }

    #[test]
    fn published_order_snapshot_is_persistent_without_cloning_protocol_state() {
        let mut dispatcher = crate::events::EventDispatcher::new();
        let uid = 0x5151;
        seed_runtime_order(&mut dispatcher, uid, OrderWorkerStatus::BuySet, 1);
        let held = dispatcher.snapshot();

        seed_runtime_order(&mut dispatcher, uid, OrderWorkerStatus::SellSet, 2);
        let fresh = dispatcher.snapshot();

        assert_eq!(
            held.orders().get(uid).unwrap().status,
            OrderWorkerStatus::BuySet
        );
        assert_eq!(
            fresh.orders().get(uid).unwrap().status,
            OrderWorkerStatus::SellSet
        );
    }
}

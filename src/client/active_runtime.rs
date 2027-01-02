//! High-level Active Lib runtime handle.
//!
//! This is the public happy-path layer: applications start one MoonProto runtime
//! and stop/drop it explicitly.

use super::*;
use parking_lot::{MutexGuard, RwLock, RwLockReadGuard};
use std::any::Any;
use std::collections::VecDeque;
use std::panic::{catch_unwind, AssertUnwindSafe};

mod commands;
mod command_queue;
pub(super) use command_queue::RuntimeControl;
use command_queue::{runtime_channel, RuntimeReceiver, RuntimeSender, reject_obsolete_command};
mod backtest;
mod telegram;
mod services;
pub use backtest::MoonBacktest;
pub use services::MoonWatchDogs;
pub use telegram::MoonTelegram;
mod handles;
mod runtime_loop;
mod types;

use crate::commands::market::PositionType;
use crate::commands::ui::SpotMarketKind;
use commands::{RuntimeCommand, StratRuntimeCommand, UiRuntimeCommand};
pub use handles::{
    MoonAccount, MoonBalances, MoonCandles, MoonChartAlerts, MoonChartText, MoonEmulator,
    MoonHistory, MoonMarkets, MoonOrders, MoonReports, MoonSettings, MoonStrategies, MoonStreamer, MoonStreams, MoonTrade,
};
use runtime_loop::runtime_loop;
pub use types::{
    ClosePositionParams, CoinCardCandlesTicket, EngineActionTicket, MoonClientError,
    MoonClientEvent, MoonClientSnapshot, MoonEventQueue, MoonEventSink, NewOrderParams,
    NewOrderTicket, OrderActionTicket, OrderSide, OrderTarget, PendingOrderParams, SellOrderParams, SplitOrderParams,
    TradesStreamMode, VStopParams,
};

#[cfg(any(test, feature = "diagnostics"))]
#[doc(hidden)]
pub const DIAG_MARKET_HISTORY_FILL_SPAN_MS: i64 = 3_600_000;

/// High-level Active Lib client for regular applications.
///
/// `MoonClient::connect` owns the protocol/runtime thread. It runs until
/// [`Self::disconnect`] or drop, keeps reconnect/subscriptions/gap recovery
/// alive, and exposes read snapshots plus user-intent commands. Applications do
/// not drive the protocol loop themselves.
pub struct MoonClient {
    server_time_delta_ms: Arc<std::sync::atomic::AtomicI64>,
    tx: RuntimeSender,
    shutdown: Arc<AtomicBool>,
    event_queue: Option<Arc<MoonEventQueue>>,
    snapshot: Arc<RwLock<Option<MoonClientSnapshot>>>,
    startup_status: Arc<RwLock<StartupStatus>>,
    #[cfg(any(test, feature = "diagnostics"))]
    err_emu_diagnostics: Arc<Mutex<super::diagnostics::ErrEmuDiagnosticsState>>,
    #[cfg(any(test, feature = "diagnostics"))]
    protocol_metrics: Arc<ProtocolMetrics>,
    /// Shared subscription registry, mirrored from the runtime client so
    /// `active_subscriptions()` can read it without a channel round-trip.
    subscription_registry: Arc<Mutex<SubscriptionRegistry>>,
    join: Mutex<Option<thread::JoinHandle<()>>>,
    lifecycle_join: Mutex<Option<thread::JoinHandle<()>>>,
}

impl MoonClient {
    /// Set this client's maximum network wait while idle, without reconnecting.
    /// Whole milliseconds are clamped to 5..=100. `None` restores the profile
    /// default (5 ms, 30 ms for Compact). UDP and queued commands wake the loop.
    pub fn set_network_idle_wait(&self, wait: Option<Duration>) {
        self.tx.set_idle_wait(wait);
    }

    /// Start the Active Lib runtime and return immediately.
    ///
    /// The one-time connect/init sequence runs inside the owned runtime thread.
    /// Readiness arrives as [`LifecycleEvent::Ready`]; startup failure arrives
    /// as [`LifecycleEvent::ConnectFailed`]. Events are delivered through the
    /// default queue adapter and can be drained with [`Self::drain_events`] and
    /// [`Self::drain_lifecycle_events`].
    ///
    /// # Panics
    /// Panics in the calling thread, including in release builds, if the application
    /// ID is zero or the generic SDK default, or the description is blank.
    /// Set your product's identity with [`ClientConfig::with_application`] before connecting.
    pub fn connect(cfg: ClientConfig, connect: ConnectConfig) -> Result<Self, MoonClientError> {
        let (sink, queue) = MoonEventSink::queue();
        Self::start_inner(cfg, connect, sink, Some(queue), None)
    }

    /// Start the Active Lib runtime with a custom event sink and return immediately.
    ///
    /// # Panics
    /// Has the same application-identity requirements as [`Self::connect`].
    pub fn connect_with_sink(
        cfg: ClientConfig,
        connect: ConnectConfig,
        sink: MoonEventSink,
    ) -> Result<Self, MoonClientError> {
        Self::start_inner(cfg, connect, sink, None, None)
    }

    /// Start the runtime and block until the one-time init sequence reaches
    /// [`LifecycleEvent::Ready`], or fail.
    ///
    /// This is a convenience for command-line tools, scripts, and tests that do
    /// one-shot work after connect. It is **not** the canonical UI path: a long
    /// running application should use [`Self::connect`] (which returns at once)
    /// and react to [`LifecycleEvent::Ready`] / [`LifecycleEvent::ConnectFailed`]
    /// from the event sink. Long-running UI code should gate work on retained
    /// lifecycle state instead of blocking a thread on readiness.
    ///
    /// The wait is a single channel receive (no busy polling). `timeout` bounds
    /// the whole connect+init wait; pick a value larger than the connect/init
    /// timeout in `connect` so a precise [`ConnectError`] surfaces before this
    /// outer bound trips. The default queue adapter stays attached, so events can
    /// still be drained after this returns.
    ///
    /// # Panics
    /// Has the same application-identity requirements as [`Self::connect`].
    pub fn connect_blocking(
        cfg: ClientConfig,
        connect: ConnectConfig,
        timeout: Duration,
    ) -> Result<Self, MoonClientError> {
        let (sink, queue) = MoonEventSink::queue();
        let (ready_tx, ready_rx) = mpsc::channel();
        let client = Self::start_inner(cfg, connect, sink, Some(queue), Some(ready_tx))?;
        match ready_rx.recv_timeout(timeout) {
            Ok(Ok(())) => Ok(client),
            Ok(Err(err)) => {
                let _ = client.disconnect();
                let _ = client.wait_finished();
                Err(MoonClientError::from(err))
            }
            Err(err) => {
                let _ = client.disconnect();
                let _ = client.wait_finished();
                Err(MoonClientError::from(err))
            }
        }
    }

    fn start_inner(
        cfg: ClientConfig,
        connect: ConnectConfig,
        event_sink: MoonEventSink,
        event_queue: Option<Arc<MoonEventQueue>>,
        ready_tx: Option<mpsc::Sender<Result<(), ConnectError>>>,
    ) -> Result<Self, MoonClientError> {
        assert!(
            cfg.application.id != 0 && cfg.application.id != 0xA282_6717_CAB9_E37E,
            "Set your own stable application ID with ClientConfig::with_application(...); zero and the generic SDK ID are not allowed"
        );
        assert!(
            !cfg.application.comment.trim().is_empty(),
            "Set a nonblank application description with ClientConfig::with_application(...)"
        );
        if let Some(initial) = &connect.init.initial_strategies {
            crate::validate_strategy_folder_paths(initial.strategies.iter().map(|row| row.path.as_ref()))?;
        }
        let (tx, rx) = runtime_channel();
        let shutdown = Arc::new(AtomicBool::new(false));
        let runtime_shutdown = Arc::clone(&shutdown);
        let (lifecycle_tx, lifecycle_rx) = mpsc::channel();
        let snapshot = Arc::new(RwLock::new(None));
        let runtime_snapshot = Arc::clone(&snapshot);
        let startup_status = Arc::new(RwLock::new(StartupStatus::default()));
        let runtime_startup_status = Arc::clone(&startup_status);
        let shared_state = ClientSharedState::new();
        let lifecycle_sink = event_sink.clone();
        let lifecycle_join = thread::spawn(move || {
            #[cfg(any(test, feature = "diagnostics"))]
            super::thread_cpu::set_diagnostic_thread_name("moonproto-lifecycle");
            while let Ok(event) = lifecycle_rx.recv() {
                if let Err(payload) =
                    catch_unwind(AssertUnwindSafe(|| lifecycle_sink.emit_lifecycle(event)))
                {
                    log::error!(
                        target: "moonproto::runtime",
                        "moonproto-lifecycle-dispatcher panicked: {}",
                        panic_payload_message(payload.as_ref())
                    );
                }
            }
        });

        let thread_shared_state = shared_state.clone();
        let join = thread::spawn(move || {
            #[cfg(any(test, feature = "diagnostics"))]
            super::thread_cpu::set_diagnostic_thread_name("moonproto-runtime");
            supervise_runtime_loop(
                cfg,
                connect,
                event_sink,
                runtime_snapshot,
                runtime_startup_status,
                rx,
                lifecycle_tx,
                runtime_shutdown,
                ready_tx,
                thread_shared_state,
            );
        });
        #[cfg(any(test, feature = "diagnostics"))]
        let err_emu_diagnostics = Arc::clone(&shared_state.err_emu_diagnostics);
        #[cfg(not(any(test, feature = "diagnostics")))]
        let _ = &shared_state;
        #[cfg(any(test, feature = "diagnostics"))]
        let protocol_metrics = Arc::clone(&shared_state.protocol_metrics);
        let subscription_registry = Arc::clone(&shared_state.subscription_registry);

        Ok(Self {
            server_time_delta_ms: Arc::clone(&shared_state.server_time_delta_ms),
            tx,
            shutdown,
            event_queue,
            snapshot,
            startup_status,
            #[cfg(any(test, feature = "diagnostics"))]
            err_emu_diagnostics,
            #[cfg(any(test, feature = "diagnostics"))]
            protocol_metrics,
            subscription_registry,
            join: Mutex::new(Some(join)),
            lifecycle_join: Mutex::new(Some(lifecycle_join)),
        })
    }

    fn runtime_restart_delay(panic_count: u32) -> Duration {
        let capped = panic_count.min(5);
        Duration::from_millis(100 * (1_u64 << capped))
    }

    /// Latest immutable read-model snapshot, cheap to clone and safe to keep in
    /// UI state.
    pub fn snapshot(&self) -> Option<Arc<crate::events::MoonStateSnapshot>> {
        read_snapshot_lock(&self.snapshot)
            .as_ref()
            .map(MoonClientSnapshot::state_arc)
    }

    /// Server identity (bot id, base-currency name, exchange code, server
    /// build/flags) from the latest published snapshot. `None` until the first
    /// snapshot is published; the value is the all-empty default until BaseCheck
    /// resolves. Convenience over `snapshot()?.server_info().clone()`.
    pub fn server_info(&self) -> Option<crate::commands::engine_api::ServerInfo> {
        self.snapshot().map(|s| s.server_info().clone())
    }

    /// Per-account metadata from the last successful AuthCheck, taken from the
    /// latest published snapshot. `None` before the client authenticates.
    pub fn auth_info(&self) -> Option<crate::commands::engine_api::AuthCheckResponse> {
        self.snapshot().and_then(|s| s.auth_info().cloned())
    }

    /// Latest per-client core clock minus OS UTC clock, in milliseconds.
    ///
    /// `None` before the first usable Ping. Zero is a valid measured offset.
    /// Independent of log subscription and snapshot publication. Use
    /// [`Self::server_utc_offset_minutes`] for a rounded timezone estimate, or
    /// [`Self::server_clock`] for conversion using the full clock difference.
    pub fn server_time_delta_ms(&self) -> Option<i64> {
        let delta = self.server_time_delta_ms.load(Ordering::Relaxed);
        (delta != i64::MIN).then_some(delta)
    }

    /// Estimated core UTC offset in minutes, rounded to the nearest 15 minutes.
    ///
    /// Positive means east of UTC: `Some(120)` means UTC+02:00. Subtract the
    /// offset from core-local timestamps to convert their timezone to UTC.
    /// Uses the latest [`Self::server_time_delta_ms`]; `None` means no usable
    /// Ping yet, while `Some(0)` is a valid UTC offset. Equal readings remain
    /// usable: no sample counter or repeated-Ping confirmation is needed.
    ///
    /// This estimates the timezone, not clock accuracy or historical DST rules.
    /// It assumes quarter-hour zones and combined clock error/delivery delay
    /// below 7.5 minutes. Halfway values round away from zero. A new Ping updates
    /// the estimate; reconnect/reset behavior matches [`Self::server_clock`].
    pub fn server_utc_offset_minutes(&self) -> Option<i64> {
        super::clock::utc_offset_minutes(self.server_time_delta_ms.load(Ordering::Relaxed))
    }

    /// Capture this client's latest clock estimate for converting report dates.
    ///
    /// Refreshed on each received Ping (normally every 0.3--1 seconds), even
    /// with `InitConfig::subscribe_logs = false`. No snapshot clone or lock.
    /// During a reconnect the last sample remains available until another Ping;
    /// a rebuilt runtime owner resets it to `None`, as does runtime termination.
    /// This uses the client's OS clock without the transport NTP correction.
    /// It includes clock error and delivery latency; for timezone-only conversion
    /// use [`Self::server_utc_offset_minutes`] instead.
    /// Current offsets do not reconstruct historical timezone/DST changes.
    pub fn server_clock(&self) -> Option<crate::ServerClock> {
        self.server_time_delta_ms().map(|delta_ms| crate::ServerClock { delta_ms })
    }

    /// Check whether legacy route-bound actions have the exchange/base fields
    /// learned from BaseCheck.
    ///
    /// This is not a general readiness check. Canonical order actions use
    /// market names or server order UIDs; currently the legacy `penalty` action
    /// is the public path that still requires this route metadata. Use
    /// [`LifecycleEvent::Ready`] for normal application readiness.
    pub fn trade_route_status(&self) -> Result<(), TradeContextError> {
        match self.snapshot() {
            Some(snapshot) => match TradeContextError::from_server_info(snapshot.server_info()) {
                Some(err) => Err(err),
                None => Ok(()),
            },
            None => Err(TradeContextError {
                missing_exchange_code: true,
                missing_base_currency_code: true,
            }),
        }
    }

    /// `true` when legacy route metadata is complete.
    ///
    /// Do not use this as the main trade-button gate; wait for
    /// [`LifecycleEvent::Ready`] and use retained order/market state.
    pub fn is_ready_to_trade(&self) -> bool {
        self.trade_route_status().is_ok()
    }

    /// Read the streams this session currently has subscribed (orderbooks,
    /// all-trades, market-maker orders).
    ///
    /// This reflects the subscription registry — the intent the active library
    /// maintains and replays across reconnect — so it stays correct even after a
    /// link loss restored the session automatically.
    pub fn active_subscriptions(&self) -> crate::client::ActiveSubscriptions {
        self.subscription_registry.lock().active_subscriptions()
    }

    /// Latest immutable read-model snapshot with a monotonic runtime-local
    /// revision.
    ///
    /// This is the UI-friendly variant of [`Self::snapshot`]: keep the last
    /// revision in your view model and skip expensive redraw preparation when
    /// it has not changed.
    pub fn snapshot_versioned(&self) -> Option<MoonClientSnapshot> {
        read_snapshot_lock(&self.snapshot).clone()
    }

    /// Revision of the latest published snapshot.
    pub fn snapshot_revision(&self) -> Option<u64> {
        self.snapshot
            .read()
            .as_ref()
            .map(MoonClientSnapshot::revision)
    }

    /// Snapshot client-side ErrEmu packet-loss counters collected while
    /// `set_err_emu` is enabled (see the "Packet Loss Test Hook" guide).
    ///
    /// This is a test/diagnostic facility — production applications should not
    /// enable ErrEmu at all. Mirrors the low-level diagnostic counters on the
    /// high-level runtime path so health/stress tests built on `MoonClient` can
    /// read the same counters.
    #[cfg(any(test, feature = "diagnostics"))]
    #[doc(hidden)]
    pub fn err_emu_diagnostics_snapshot(&self) -> crate::client::ErrEmuDiagnostics {
        let configured_rate = ERR_EMU_RATE.load(Ordering::Relaxed);
        self.err_emu_diagnostics.lock().snapshot(configured_rate)
    }

    /// Snapshot protocol/runtime CPU counters for tests and diagnostics.
    #[cfg(any(test, feature = "diagnostics"))]
    #[doc(hidden)]
    pub fn protocol_metrics_snapshot(&self) -> ProtocolMetricsSnapshot {
        self.protocol_metrics.snapshot(0)
    }

    /// Hidden FireTest hook: drop outgoing datagrams inside the runtime owner.
    ///
    /// Normal applications must not use this. FireTest uses it to emulate a NAT
    /// blackhole and verify reconnect/subscription recovery on the public
    /// `MoonClient` path.
    #[cfg(any(test, feature = "diagnostics"))]
    #[doc(hidden)]
    pub fn debug_set_outgoing_blackhole(&self, enabled: bool) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::DebugOutgoingBlackhole(enabled))
    }

    /// FireTest: deliver a stale stream-control request without changing local intent.
    #[cfg(any(test, feature = "diagnostics"))]
    #[doc(hidden)]
    pub fn debug_send_trades_subscription(&self, subscribe: bool) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::DebugSendTradesSubscription(subscribe))
    }

    /// Hidden FireTest hook: reset client-side ErrEmu counters inside the
    /// runtime owner.
    #[cfg(any(test, feature = "diagnostics"))]
    #[doc(hidden)]
    pub fn debug_reset_err_emu_diagnostics(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::DebugResetErrEmuDiagnostics)
    }

    /// Diagnostics-only retained-history fixture hook.
    ///
    /// Fills every retained-history ring for `market_name` to its configured
    /// effective capacity with chronological synthetic rows, then returns only
    /// after the history worker has published the data. Regular builds do not
    /// contain this method.
    #[cfg(any(test, feature = "diagnostics"))]
    #[doc(hidden)]
    pub fn diag_fill_market_history_to_capacity(
        &self,
        market_name: impl Into<String>,
        now_ms: i64,
        span_ms: i64,
    ) -> Result<bool, MoonClientError> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.tx
            .send(RuntimeCommand::DiagFillMarketHistoryToCapacity {
                market_name: market_name.into(),
                now_time: crate::MoonTime::from_unix_millis(now_ms),
                span_ms,
                reply: reply_tx,
            })
            .map_err(|_| MoonClientError::RuntimeStopped)?;
        reply_rx.recv().map_err(|_| MoonClientError::RuntimeStopped)
    }

    #[cfg(any(test, feature = "diagnostics"))]
    #[doc(hidden)]
    pub fn diag_fill_market_history_to_capacity_default_span(
        &self,
        market_name: impl Into<String>,
        now_ms: i64,
    ) -> Result<bool, MoonClientError> {
        self.diag_fill_market_history_to_capacity(
            market_name,
            now_ms,
            DIAG_MARKET_HISTORY_FILL_SPAN_MS,
        )
    }

    /// Drain typed events produced by the Active Lib runtime.
    pub fn drain_events_into(&self, out: &mut Vec<crate::events::Event>) {
        if let Some(queue) = &self.event_queue {
            queue.drain_events_into(out);
        }
    }

    /// Drain typed events produced by the Active Lib runtime.
    pub fn drain_events(&self) -> Vec<crate::events::Event> {
        self.event_queue
            .as_ref()
            .map(|queue| queue.drain_events())
            .unwrap_or_default()
    }

    /// Try to receive one event without blocking.
    pub fn try_recv_event(&self) -> Option<crate::events::Event> {
        self.event_queue
            .as_ref()
            .and_then(|queue| queue.try_recv_event())
    }

    /// Drain lifecycle events observed by the runtime.
    pub fn drain_lifecycle_events_into(&self, out: &mut Vec<LifecycleEvent>) {
        if let Some(queue) = &self.event_queue {
            queue.drain_lifecycle_events_into(out);
        }
    }

    /// Drain lifecycle events observed by the runtime.
    pub fn drain_lifecycle_events(&self) -> Vec<LifecycleEvent> {
        self.event_queue
            .as_ref()
            .map(|queue| queue.drain_lifecycle_events())
            .unwrap_or_default()
    }

    /// Try to receive one lifecycle event without blocking.
    pub fn try_recv_lifecycle_event(&self) -> Option<LifecycleEvent> {
        self.event_queue
            .as_ref()
            .and_then(|queue| queue.try_recv_lifecycle_event())
    }

    /// Order intent API. The live `Orders` state remains owned by the runtime.
    pub fn orders(&self) -> MoonOrders {
        MoonOrders {
            tx: self.tx.clone(),
        }
    }

    /// Market-level canonical v4 trade intent API.
    pub fn trade(&self) -> MoonTrade {
        MoonTrade {
            tx: self.tx.clone(),
        }
    }

    /// Stream subscription API for orderbooks and trades.
    pub fn streams(&self) -> MoonStreams<'_> {
        MoonStreams { client: self }
    }

    /// Manual refresh of core-calculated volumes and deltas.
    pub fn markets(&self) -> MoonMarkets<'_> {
        MoonMarkets { client: self }
    }

    /// Balance refresh and transfer operations.
    pub fn balances(&self) -> MoonBalances<'_> {
        MoonBalances { client: self }
    }

    /// Account-level Engine API actions and account metadata refreshes.
    pub fn account(&self) -> MoonAccount<'_> {
        MoonAccount { client: self }
    }

    /// UI/settings command API.
    pub fn settings(&self) -> MoonSettings<'_> {
        MoonSettings { client: self }
    }

    /// Configure the core's Moon Streamer and request its diagnostics.
    pub fn moon_streamer(&self) -> MoonStreamer<'_> {
        MoonStreamer { client: self }
    }

    /// Remote Telegram account setup and service controls on the core.
    pub fn telegram(&self) -> MoonTelegram<'_> {
        MoonTelegram { client: self }
    }

    /// Chart-trade emulator command API.
    pub fn emulator(&self) -> MoonEmulator<'_> {
        MoonEmulator { client: self }
    }

    /// Demand-driven candle request API.
    pub fn candles(&self) -> MoonCandles<'_> {
        MoonCandles { client: self }
    }

    /// Latest passive connection and Init progress snapshot.
    ///
    /// Poll this from the application's existing UI/status update loop while
    /// waiting for [`LifecycleEvent::Ready`]. It reports useful Sliced receive
    /// progress and channel measurements without enabling protocol diagnostics
    /// or installing a packet-level callback.
    pub fn startup_status(&self) -> StartupStatus {
        *self.startup_status.read()
    }

    /// Demand-driven accumulated chart history from the connected core.
    pub fn history(&self) -> MoonHistory<'_> {
        MoonHistory { client: self }
    }

    /// Strategy-state command API.
    pub fn strategies(&self) -> MoonStrategies<'_> {
        MoonStrategies { client: self }
    }

    /// Chart-alert command API.
    pub fn chart_alerts(&self) -> MoonChartAlerts<'_> {
        MoonChartAlerts { client: self }
    }

    /// Core-built chart-text command API.
    pub fn chart_text(&self) -> MoonChartText<'_> {
        MoonChartText { client: self }
    }

    /// Subscribe to one orderbook by market name.
    pub(crate) fn subscribe_orderbook(
        &self,
        market_name: impl Into<String>,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::SubscribeOrderBook(market_name.into()))
    }

    /// Subscribe to several orderbooks by market name.
    pub(crate) fn subscribe_orderbooks<I, S>(&self, market_names: I) -> Result<(), MoonClientError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.send_no_reply(RuntimeCommand::SubscribeOrderBooks(
            market_names.into_iter().map(Into::into).collect(),
        ))
    }

    /// Unsubscribe from one orderbook by market name.
    pub(crate) fn unsubscribe_orderbook(
        &self,
        market_name: impl Into<String>,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::UnsubscribeOrderBook(market_name.into()))
    }

    /// Unsubscribe from several orderbooks by market name.
    pub(crate) fn unsubscribe_orderbooks<I, S>(
        &self,
        market_names: I,
    ) -> Result<(), MoonClientError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.send_no_reply(RuntimeCommand::UnsubscribeOrderBooks(
            market_names.into_iter().map(Into::into).collect(),
        ))
    }

    /// Unsubscribe from all orderbooks remembered in the reconnect registry.
    pub(crate) fn unsubscribe_all_orderbooks(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::UnsubscribeAllOrderBooks)
    }

    /// Subscribe to all trades and retain Active Lib data for all markets.
    pub(crate) fn subscribe_all_trades(
        &self,
        mode: TradesStreamMode,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::SubscribeAllTrades(
            mode.want_market_makers(),
        ))
    }

    /// Subscribe to all trades on the wire while retaining Active Lib data for
    /// all markets when `market_names` is empty, or for the given markets.
    pub(crate) fn subscribe_trades_for<I, S>(
        &self,
        mode: TradesStreamMode,
        market_names: I,
    ) -> Result<(), MoonClientError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.send_no_reply(RuntimeCommand::SubscribeTradesFor {
            want_mm: mode.want_market_makers(),
            markets: market_names.into_iter().map(Into::into).collect(),
        })
    }

    /// Keep the all-trades stream disabled across reconnects.
    pub(crate) fn unsubscribe_all_trades(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::UnsubscribeAllTrades)
    }

    /// Report DB schema/live/catch-up API.
    pub fn reports(&self) -> MoonReports {
        MoonReports {
            tx: self.tx.clone(),
        }
    }

    /// Set local retained-history delta policy.
    pub(crate) fn set_deltas_by_trades(&self, enabled: bool) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::SetDeltasByTrades(enabled))
    }

    /// Subscribe to live TF candle updates and remember the intent for reconnect.
    pub(crate) fn subscribe_candles<I, S>(
        &self,
        market_names: I,
        kind: crate::commands::candles::DeepHistoryKind,
    ) -> Result<(), MoonClientError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.send_no_reply(RuntimeCommand::SubscribeCandles {
            markets: market_names.into_iter().map(Into::into).collect(),
            kind,
        })
    }

    /// Unsubscribe from live TF candle updates and update the reconnect intent.
    pub(crate) fn unsubscribe_candles<I, S>(&self, market_names: I) -> Result<(), MoonClientError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.send_no_reply(RuntimeCommand::UnsubscribeCandles(
            market_names.into_iter().map(Into::into).collect(),
        ))
    }

    /// Request a fresh balance snapshot through the active runtime.
    pub(crate) fn refresh_balances(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::BalanceRefresh)
    }

    /// Request a fresh hedge-mode value and return immediately.
    ///
    /// Completion arrives through `Event::Account`; read the current value from
    /// `snapshot().account().hedge_mode()`.
    pub(crate) fn refresh_hedge_mode(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::AccountHedgeModeRefresh)
    }

    /// Request fresh API-key expiration metadata and return immediately.
    ///
    /// Completion arrives through `Event::Account`; read the current value from
    /// `snapshot().account().api_expiration()`.
    pub(crate) fn refresh_api_expiration_time(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::AccountApiExpirationRefresh)
    }

    /// Request transferable asset refresh for Spot, Futures, and Quarterly.
    ///
    /// This returns as soon as the intent is queued. Repeated full-refresh intents
    /// within five seconds share the already requested state and do not generate
    /// more Engine API calls. The runtime applies each response to
    /// `snapshot().transfer_assets()`, emits per-wallet
    /// `Event::TransferAssets`, and emits `TransferAssetsEvent::RefreshCompleted`
    /// after all wallet kinds have answered.
    pub(crate) fn refresh_transfer_assets(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::TransferAssetsRefresh)
    }

    /// Request transferable asset refresh for one wallet kind.
    pub(crate) fn refresh_transfer_assets_kind(
        &self,
        kind: crate::state::ExchangeKind,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::TransferAssetsRefreshKind(kind))
    }

    /// Cancel all exchange orders through Engine API and return immediately.
    pub(crate) fn cancel_all_orders(&self) -> Result<EngineActionTicket, MoonClientError> {
        self.queue_engine_action(
            crate::events::EngineActionKind::CancelAllOrders,
            crate::commands::engine_request::cancel_all_orders(),
        )
    }

    /// Set leverage for a market through Engine API and return immediately.
    pub(crate) fn set_leverage(
        &self,
        market: impl AsRef<str>,
        new_leverage: i32,
    ) -> Result<EngineActionTicket, MoonClientError> {
        let market = market.as_ref();
        self.queue_engine_action(
            crate::events::EngineActionKind::SetLeverage {
                market: market.to_string(),
                new_leverage,
            },
            crate::commands::engine_request::set_leverage(market, new_leverage),
        )
    }

    /// Set account hedge mode through Engine API and return immediately.
    pub(crate) fn set_hedge_mode(
        &self,
        hedge_mode: bool,
    ) -> Result<EngineActionTicket, MoonClientError> {
        self.queue_engine_action(
            crate::events::EngineActionKind::SetHedgeMode { hedge_mode },
            crate::commands::engine_request::set_hedge_mode(hedge_mode),
        )
    }

    /// Change position type for a market through Engine API and return immediately.
    pub(crate) fn change_position_type(
        &self,
        market: impl AsRef<str>,
        position_type: PositionType,
    ) -> Result<EngineActionTicket, MoonClientError> {
        let market = market.as_ref();
        self.queue_engine_action(
            crate::events::EngineActionKind::ChangePositionType {
                market: market.to_string(),
                position_type,
            },
            crate::commands::engine_request::change_position_type(market, position_type, false),
        )
    }

    /// Convert dust to BNB through Engine API and return immediately.
    pub(crate) fn convert_dust_bnb(&self) -> Result<EngineActionTicket, MoonClientError> {
        self.queue_engine_action(
            crate::events::EngineActionKind::ConvertDustBnb,
            crate::commands::engine_request::convert_dust_bnb(),
        )
    }

    /// Confirm risk limit for a market through Engine API and return immediately.
    pub(crate) fn confirm_risk_limit(
        &self,
        market: impl AsRef<str>,
    ) -> Result<EngineActionTicket, MoonClientError> {
        let market = market.as_ref();
        self.queue_engine_action(
            crate::events::EngineActionKind::ConfirmRiskLimit {
                market: market.to_string(),
            },
            crate::commands::engine_request::confirm_risk_limit(market),
        )
    }

    /// Set MA mode through Engine API and return immediately.
    pub(crate) fn set_ma_mode(&self, ma_mode: bool) -> Result<EngineActionTicket, MoonClientError> {
        self.queue_engine_action(
            crate::events::EngineActionKind::SetMaMode { ma_mode },
            crate::commands::engine_request::set_ma_mode(ma_mode),
        )
    }

    /// Transfer an asset between exchange wallets through Engine API and return immediately.
    pub(crate) fn transfer_asset(
        &self,
        asset: impl AsRef<str>,
        qty: f64,
        from: crate::state::ExchangeKind,
        to: crate::state::ExchangeKind,
    ) -> Result<EngineActionTicket, MoonClientError> {
        let asset = asset.as_ref();
        self.queue_engine_action(
            crate::events::EngineActionKind::TransferAsset {
                asset: asset.to_string(),
                qty,
                from,
                to,
            },
            crate::commands::engine_request::do_transfer_asset(
                asset,
                qty,
                from.to_byte(),
                to.to_byte(),
            ),
        )
    }

    /// Reload orderbook data through Engine API and return immediately.
    pub(crate) fn reload_order_book(&self) -> Result<EngineActionTicket, MoonClientError> {
        self.queue_engine_action(
            crate::events::EngineActionKind::ReloadOrderBook,
            crate::commands::engine_request::reload_order_book(),
        )
    }

    /// Request CoinCard deep-history candles and return immediately.
    ///
    /// These are demand-driven CoinCard/deep-history candles. They are separate
    /// from the retained 5m candles that Active Lib loads and maintains from
    /// trades. Completion arrives as `Event::CoinCardCandles`; read the latest
    /// rows through `snapshot().coin_card_candles()`.
    pub(crate) fn request_coin_card_candles(
        &self,
        market: impl Into<String>,
        ticks: crate::commands::candles::DeepHistoryKind,
    ) -> Result<CoinCardCandlesTicket, MoonClientError> {
        let market = market.into();
        let payload = crate::commands::candles::get_coin_card_candles(&market, ticks);
        let ticket = CoinCardCandlesTicket {
            market,
            kind: ticks,
            request_uid: engine_request_uid(&payload),
        };
        self.send_no_reply(RuntimeCommand::CoinCardCandles {
            ticket: ticket.clone(),
            payload,
        })?;
        Ok(ticket)
    }

    pub(crate) fn request_market_history(
        &self,
        market: String,
        method: EngineMethod,
        heatmap: bool,
    ) -> Result<crate::state::MarketHistoryTicket, MoonClientError> {
        let request_id = loop {
            let value = rand::random::<u64>();
            if value != 0 {
                break value;
            }
        };
        let ticket = crate::state::MarketHistoryTicket::chart(market, request_id, heatmap);
        self.send_no_reply(RuntimeCommand::MarketHistory(ticket.clone(), method))?;
        Ok(ticket)
    }

    fn queue_engine_action(
        &self,
        kind: crate::events::EngineActionKind,
        payload: Vec<u8>,
    ) -> Result<EngineActionTicket, MoonClientError> {
        let ticket = EngineActionTicket {
            kind: kind.clone(),
            request_uid: engine_request_uid(&payload),
            method: engine_request_method(&payload)
                .unwrap_or(crate::commands::engine_api::EngineMethod::None),
        };
        self.send_no_reply(RuntimeCommand::EngineAction {
            kind,
            ticket: ticket.clone(),
            payload,
        })?;
        Ok(ticket)
    }

    /// Request a fresh UI/settings snapshot through the active runtime.
    ///
    /// The command returns after being queued. Completion arrives as
    /// `Event::Settings(SettingsEvent::ClientSettingsUpdated)`, and the latest
    /// value is readable through `snapshot().settings().client_settings`.
    pub(crate) fn request_client_settings(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::SettingsRequest))
    }

    /// Set the market-maker orders subscription flag.
    pub(crate) fn set_mm_orders_subscription(
        &self,
        subscribe: bool,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::MmSubscribe(subscribe)))
    }

    /// Request the core AutoDetect/passive-mode state.
    pub(crate) fn set_auto_detect_active(&self, active: bool) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::AutoDetect(active)))
    }

    /// Request the kernel's current safe-share config snapshot.
    pub(crate) fn request_shared_config(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::SharedConfigRequest))
    }

    /// Send a safe-share config blob (gzip MBSP payload) to apply on the kernel.
    pub(crate) fn send_shared_config_blob(&self, data: Vec<u8>) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::SendSharedConfig(data)))
    }

    /// Send a full client-settings snapshot.
    pub(crate) fn send_settings(
        &self,
        settings: crate::commands::ui::ClientSettingsCommand,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::SendSettings(settings)))
    }

    /// Set local Active Lib market-delta policy.
    ///
    /// This is deliberately not a server settings field: it is local terminal
    /// policy, and the runtime applies it to retained `Market` analytics state.
    pub(crate) fn set_exclude_blacklisted_markets_from_exchange_delta(
        &self,
        exclude: bool,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::SetExcludeBlacklistedMarketsFromExchangeDelta(exclude))
    }

    /// Request a MoonBot version update.
    pub(crate) fn request_version_update(
        &self,
        version_name: impl Into<String>,
        is_release: bool,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::UpdateVersion {
            version_name: version_name.into(),
            is_release,
        }))
    }

    /// Switch DEX mode.
    pub(crate) fn switch_dex(&self, dex_name: impl Into<String>) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::SwitchDex(
            dex_name.into(),
        )))
    }

    /// Switch spot mode.
    pub(crate) fn switch_spot(&self, spot: SpotMarketKind) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::SwitchSpot(spot)))
    }

    /// Queue a leverage-management settings update.
    pub(crate) fn manage_leverage(
        &self,
        cmd: crate::commands::ui::LevManage,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::LevManage(cmd)))
    }

    /// Ask the MoonBot core to start/restart the market runtime now.
    pub(crate) fn restart_now(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::RestartNow))
    }

    /// Request a graceful shutdown of the connected MoonBot core.
    pub(crate) fn request_core_shutdown(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::Shutdown))
    }

    /// Request the latest license/module/MoonCredits state.
    pub(crate) fn request_kernel_license_state(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(
            UiRuntimeCommand::KernelLicenseStateRequest,
        ))
    }

    /// Queue emulated chart trades.
    pub(crate) fn send_emulated_trades(
        &self,
        market_index: u16,
        base_time: f64,
        points: Vec<crate::commands::ui::EmuTradePoint>,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::EmuTrades {
            market_index,
            base_time,
            points,
        }))
    }

    /// Queue a trigger-management update.
    pub(crate) fn manage_triggers(
        &self,
        action: u8,
        all_markets: bool,
        markets: Vec<u16>,
        keys: Vec<u16>,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::TriggerManage {
            action,
            all_markets,
            markets,
            keys,
        }))
    }

    /// Queue a reset-profit request.
    pub(crate) fn reset_profit(&self, kind: u8) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::ResetProfit(kind)))
    }

    /// Queue an arbitrage-activation notify; `valid_days` is the protocol
    /// day-float form derived from `MoonTime`.
    pub(crate) fn notify_arb_activation(&self, valid_days: f64) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::ArbActivateNotify(
            valid_days,
        )))
    }

    pub(crate) fn sync_alert_object(
        &self,
        cmd: crate::commands::ui::AlertObjectCommand,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::AlertObject(cmd)))
    }

    pub(crate) fn request_alert_snapshot(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::AlertSnapshotRequest))
    }

    pub(crate) fn send_chart_text_state(
        &self,
        cmd: crate::commands::ui::ChartTextStateCommand,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Ui(UiRuntimeCommand::ChartTextState(cmd)))
    }

    /// Send a strategy sell-price update.
    pub(crate) fn strat_sell_price_update(
        &self,
        strategy_id: u64,
        sell_price: f64,
    ) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::Strat(
            StratRuntimeCommand::SellPriceUpdate {
                strategy_id,
                sell_price,
            },
        ))
    }

    /// Delete one strategy or folder.
    pub(crate) fn strat_delete(
        &self,
        strategy_id: u64,
        folder_path: impl Into<String>,
    ) -> Result<(), MoonClientError> {
        let folder_path = folder_path.into();
        crate::strategy_path::validate(&folder_path)?;
        self.send_no_reply(RuntimeCommand::Strat(StratRuntimeCommand::Delete { strategy_id, folder_path }))
    }

    /// Synchronize the Active Lib local strategy list after a terminal edit.
    ///
    /// The runtime uses the live strategy schema fetched during Init, so callers
    /// do not carry serializer field hardcode. The call only queues the intent;
    /// it does not overwrite core-confirmed strategy snapshots. Confirmation or
    /// supersession arrives later through `Event::Strat`.
    pub(crate) fn send_strategy_snapshot_batch(
        &self,
        strategies: Vec<crate::commands::strategy_serializer::StrategySnapshot>,
        apply_to_orders: bool,
    ) -> Result<(), MoonClientError> {
        for row in &strategies {
            crate::strategy_path::validate(&row.path)?;
        }
        self.send_no_reply(RuntimeCommand::StrategySnapshotBatch(strategies, apply_to_orders))
    }

    /// Change a local strategy checked flag in the active runtime state.
    pub(crate) fn set_strategy_checked(
        &self,
        strategy_id: u64,
        checked: bool,
    ) -> Result<(), MoonClientError> {
        self.tx
            .send(RuntimeCommand::StrategySetChecked {
                strategy_id,
                checked,
            })
            .map_err(|_| MoonClientError::RuntimeStopped)
    }

    /// Send checked-state delta if any local strategy changed.
    pub(crate) fn send_strategy_checked_delta(&self) -> Result<(), MoonClientError> {
        self.send_no_reply(RuntimeCommand::StrategySendCheckedDelta)
    }

    /// Request runtime shutdown and return immediately.
    pub fn disconnect(&self) -> Result<(), MoonClientError> {
        self.shutdown.store(true, Ordering::Relaxed);
        let _ = self.tx.send(RuntimeCommand::Stop);
        Ok(())
    }

    /// Alias for [`Self::disconnect`].
    pub fn stop(&self) -> Result<(), MoonClientError> {
        self.disconnect()
    }

    /// Wait until the runtime thread exits.
    pub fn wait_finished(&self) -> Result<(), MoonClientError> {
        if let Some(join) = lock_runtime_mutex(&self.join, "runtime join").take() {
            join.join().map_err(|_| MoonClientError::RuntimeStopped)?;
        }
        if let Some(join) = lock_runtime_mutex(&self.lifecycle_join, "lifecycle join").take() {
            join.join().map_err(|_| MoonClientError::RuntimeStopped)?;
        }
        Ok(())
    }

    fn send_no_reply(&self, cmd: RuntimeCommand) -> Result<(), MoonClientError> {
        self.tx
            .send(cmd)
            .map_err(|_| MoonClientError::RuntimeStopped)
    }
}

#[allow(clippy::too_many_arguments)]
fn supervise_runtime_loop(
    cfg: ClientConfig,
    connect: ConnectConfig,
    event_sink: MoonEventSink,
    snapshot: Arc<RwLock<Option<MoonClientSnapshot>>>,
    startup_status: Arc<RwLock<StartupStatus>>,
    rx: RuntimeReceiver,
    lifecycle_tx: mpsc::Sender<LifecycleEvent>,
    runtime_shutdown: Arc<AtomicBool>,
    ready_tx: Option<mpsc::Sender<Result<(), ConnectError>>>,
    shared_state: ClientSharedState,
) {
    let market_history_sizing = cfg.market_history;
    let mut connect = connect;
    let mut market_reinit = false;
    let mut panic_count = 0_u32;
    let mut deferred_commands = VecDeque::new();

    while !runtime_shutdown.load(Ordering::Relaxed) {
        let result = catch_unwind(AssertUnwindSafe(|| {
            let mut client = Client::new_with_shared(cfg.clone(), shared_state.clone());
            client.set_runtime_shutdown_flag(Arc::clone(&runtime_shutdown));
            client.set_lifecycle_event_sender(Some(lifecycle_tx.clone()));
            let mut dispatcher = crate::events::EventDispatcher::new();
            dispatcher.set_market_history_sizing(market_history_sizing);
            dispatcher.set_full_markets(shared_state.subscription_registry.lock().full_markets.clone());

            runtime_loop(
                client,
                dispatcher,
                &rx,
                event_sink.clone(),
                Arc::clone(&snapshot),
                Arc::clone(&startup_status),
                connect.clone(),
                ready_tx.clone(),
                &mut deferred_commands,
                market_reinit,
            )
        }));

        match result {
            Ok(false) => break,
            Ok(true) => {
                market_reinit = true;
                rx.discard_previous_market();
                for command in deferred_commands.drain(..) { reject_obsolete_command(command); }
                *startup_status.write() = StartupStatus::default();
                let mut registry = shared_state.subscription_registry.lock();
                connect.init.subscribe_logs = registry.logs_sub.unwrap_or(connect.init.subscribe_logs);
                connect.init.subscribe_trades = if matches!(registry.trades_storage_scope, crate::state::TradeStorageScope::All) {
                    registry.all_trades_intent.subscription().map(|sub| if sub.want_mm {
                        TradesStreamMode::TradesAndMarketMakers
                    } else { TradesStreamMode::TradesOnly })
                } else { None };
                connect.init.initial_strategies = None;
                connect.init.subscribe_orderbooks.clear();
                *registry = SubscriptionRegistry {
                    logs_sub: Some(connect.init.subscribe_logs),
                    full_markets: registry.full_markets.take(),
                    ..Default::default()
                };
                super::subscriptions::refresh_subscription_summary(&shared_state.subscription_summary,
                    &shared_state.subscription_trade_storage_intent, &registry);
            },
            Err(payload) => {
                panic_count = panic_count.saturating_add(1);
                let message = panic_payload_message(payload.as_ref());
                log::error!(
                    target: "moonproto::runtime",
                    "moonproto-runtime panicked; rebuilding protocol owner and reconnecting: {message}"
                );
                if runtime_shutdown.load(Ordering::Relaxed) {
                    break;
                }
                {
                    let mut status = startup_status.write();
                    status.state = StartupState::Reconnecting;
                    status.reconnect_count = status.reconnect_count.saturating_add(1);
                }
                if let Some(last) = snapshot.write().as_mut() {
                    last.invalidate_balance_confirmation();
                }
                let _ = lifecycle_tx.send(LifecycleEvent::Reconnecting);
                thread::sleep(MoonClient::runtime_restart_delay(panic_count));
            }
        }
    }

    *snapshot.write() = None;
    shared_state.server_time_delta_ms.store(i64::MIN, Ordering::Relaxed);
    if runtime_shutdown.load(Ordering::Relaxed) {
        startup_status.write().state = StartupState::Disconnected;
    }
}

fn panic_payload_message(payload: &(dyn Any + Send)) -> String {
    if let Some(value) = payload.downcast_ref::<&'static str>() {
        (*value).to_string()
    } else if let Some(value) = payload.downcast_ref::<String>() {
        value.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

fn lock_runtime_mutex<'a, T>(mutex: &'a Mutex<T>, _name: &'static str) -> MutexGuard<'a, T> {
    mutex.lock()
}

fn read_snapshot_lock(
    lock: &RwLock<Option<MoonClientSnapshot>>,
) -> RwLockReadGuard<'_, Option<MoonClientSnapshot>> {
    lock.read()
}

impl Drop for MoonClient {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        let _ = self.tx.send(RuntimeCommand::Stop);
        if let Some(join) = self.join.get_mut().take() {
            let _ = join.join();
        }
        if let Some(join) = self.lifecycle_join.get_mut().take() {
            let _ = join.join();
        }
    }
}

#[cfg(test)]
mod moon_streamer_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_clock_follows_each_clients_ping_without_logs_or_snapshots() {
        fn pair() -> (Client, MoonClient, ClientSharedState) {
            let shared = ClientSharedState::new();
            let mut owner = Client::new_with_shared(
                ClientConfig::new("127.0.0.1", 9, [0; 16], [0; 16]).without_ntp(), shared.clone(),
            );
            owner.set_logs_subscription(false);
            let (tx, _) = runtime_channel();
            let public = MoonClient {
                server_time_delta_ms: Arc::clone(&shared.server_time_delta_ms),
                tx,
                shutdown: Default::default(),
                event_queue: None,
                snapshot: Default::default(),
                startup_status: Default::default(),
                err_emu_diagnostics: Default::default(),
                protocol_metrics: Default::default(),
                subscription_registry: Arc::clone(&shared.subscription_registry),
                join: Default::default(),
                lifecycle_join: Default::default(),
            };
            (owner, public, shared)
        }
        fn ping(owner: &mut Client, delta_ms: i64) {
            let raw_now = 46_000.0;
            let mut payload = vec![0; control::PING_SIZE];
            let initial = raw_now + delta_ms as f64 / crate::time::MILLISECONDS_PER_DAY;
            payload[8..16].copy_from_slice(&initial.to_le_bytes());
            // Transport NTP correction must not change the report clock.
            assert!(owner.apply_ping_and_build_response(&payload, raw_now, raw_now + 1.0, 0, 0).is_some());
        }

        let (mut owner_a, a, shared_a) = pair();
        let (mut owner_b, b, _) = pair();
        assert_eq!(a.server_time_delta_ms(), None);
        assert_eq!(a.server_clock(), None);
        assert_eq!(a.server_utc_offset_minutes(), None);
        assert!(!a.active_subscriptions().server_logs);
        ping(&mut owner_a, 10_800_125);
        ping(&mut owner_b, -18_000_250);
        assert_eq!(a.server_time_delta_ms(), Some(10_800_125));
        assert_eq!(b.server_time_delta_ms(), Some(-18_000_250));
        assert_eq!(a.server_utc_offset_minutes(), Some(180));
        assert_eq!(b.server_utc_offset_minutes(), Some(-300));
        assert!(a.snapshot().is_none());
        let page_clock = a.server_clock().unwrap();
        let raw_report_ms = 1_800_010_800_248;
        assert_eq!(page_clock.report_millis_to_utc(raw_report_ms).unwrap().unix_millis(), 1_800_000_000_123);

        // A clock jump is visible on the next Ping, without re-initialization.
        ping(&mut owner_a, 14_400_125);
        assert_eq!(a.server_time_delta_ms(), Some(14_400_125));
        assert_eq!(a.server_utc_offset_minutes(), Some(240));
        assert_eq!(page_clock.server_time_delta_ms(), 10_800_125);
        assert_eq!(b.server_time_delta_ms(), Some(-18_000_250));
        ping(&mut owner_a, 0);
        assert_eq!(a.server_time_delta_ms(), Some(0));
        assert_eq!(a.server_utc_offset_minutes(), Some(0));
        assert!(owner_a.apply_ping_and_build_response(&[], 0.0, 0.0, 0, 0).is_none());
        assert_eq!(a.server_time_delta_ms(), Some(0));

        for (delta_ms, minutes) in [
            (7_204_000, 120), (-7_204_000, -120),
            (19_800_040, 330), (20_699_960, 345), (-12_600_040, -210),
            (449_999, 0), (-449_999, 0),
            (450_000, 15), (-450_000, -15), (450_001, 15), (-450_001, -15),
        ] {
            // Fresh equal Pings and repeated reads all give the same usable offset.
            for _ in 0..2 {
                ping(&mut owner_a, delta_ms);
                assert_eq!(a.server_utc_offset_minutes(), Some(minutes), "delta={delta_ms}");
                assert_eq!(a.server_utc_offset_minutes(), Some(minutes));
                assert_eq!(a.server_time_delta_ms(), Some(delta_ms));
            }
        }
        assert_eq!(b.server_utc_offset_minutes(), Some(-300));

        // The public handle must follow a rebuilt owner, not its dropped source.
        let cfg = owner_a.cfg.clone();
        drop(owner_a);
        let mut rebuilt = Client::new_with_shared(cfg, shared_a);
        assert_eq!(a.server_clock(), None);
        assert_eq!(a.server_utc_offset_minutes(), None);
        ping(&mut rebuilt, -3_600_000);
        assert_eq!(a.server_time_delta_ms(), Some(-3_600_000));
        assert_eq!(a.server_utc_offset_minutes(), Some(-60));
    }

    #[test]
    fn public_requests_can_be_queued_before_any_snapshot() {
        let (tx, rx) = runtime_channel();
        let client = MoonClient {
            server_time_delta_ms: Arc::new(std::sync::atomic::AtomicI64::new(i64::MIN)),
            tx,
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
        client.streams().subscribe_trades_for(TradesStreamMode::TradesOnly, ["BTCUSDT"]).unwrap();
        let ticket = client.history().request_chart("BTCUSDT").unwrap();
        assert!(client.snapshot().is_none());
        assert!(matches!(rx.try_recv().unwrap(), RuntimeCommand::SubscribeTradesFor { want_mm: false, .. }));
        assert!(matches!(rx.try_recv().unwrap(), RuntimeCommand::MarketHistory(queued, EngineMethod::RequestMarketHistory) if queued == ticket));
        assert!(!ticket.wants_heatmap());
        let map = client.history().request_chart_with_heatmap("BTCUSDT").unwrap();
        assert!(matches!(rx.try_recv().unwrap(), RuntimeCommand::MarketHistory(queued, EngineMethod::RequestMarketHistory)
            if queued == map && queued.wants_heatmap()));
        let manual = client.history().request_server_chart("BTCUSDT").unwrap();
        assert_ne!(manual.id(), ticket.id());
        assert!(matches!(rx.try_recv().unwrap(), RuntimeCommand::MarketHistory(queued, EngineMethod::RequestServerChart) if queued == manual));
        let uid = client.settings().request_core_update("MoonBot-N6", false).unwrap();
        assert_ne!(uid, 0);
        assert!(matches!(rx.try_recv().unwrap(), RuntimeCommand::Ui(UiRuntimeCommand::CoreUpdate {
            uid: queued, version_name, is_release: false,
        }) if queued == uid && version_name == "MoonBot-N6"));
        for enabled in [true, false] {
            let ticket = client.settings().set_extreme_memory_mode(enabled).unwrap();
            let RuntimeCommand::EngineAction { kind, ticket: queued, payload } = rx.try_recv().unwrap() else {
                panic!("RAM mode action");
            };
            assert_eq!(queued, ticket);
            assert_eq!(kind, crate::events::EngineActionKind::SetExtremeMemoryMode { enabled });
            assert_eq!(payload[0], 2);
            assert_eq!(payload[11], 40);
            assert_eq!(&payload[12..], &[0, 0, 0, 0, 0, 0, 1, 0, 0, 0, u8::from(enabled)]);
            assert_eq!(engine_request_uid(&payload), ticket.request_uid);
        }
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn strategy_public_api_preserves_edit_flags_and_start_stop_uids() {
        let (tx, rx) = runtime_channel();
        let client = MoonClient {
            server_time_delta_ms: Arc::new(std::sync::atomic::AtomicI64::new(i64::MIN)),
            tx,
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
        assert!(client.strategies().delete(0, "bad//path").is_err());
        let encoded = crate::join_strategy_path(["A/B", "x\"y"]).unwrap();
        client.strategies().delete(0, &encoded).unwrap();
        assert!(matches!(rx.try_recv().unwrap(),
            RuntimeCommand::Strat(StratRuntimeCommand::Delete { strategy_id: 0, folder_path }) if folder_path == encoded));
        let start = client.strategies().start().unwrap();
        let stop = client.strategies().stop().unwrap();
        assert_ne!(start, stop);
        for (uid, expected_start) in [(start, true), (stop, false)] {
            assert_ne!(uid, 0);
            assert!(matches!(rx.try_recv().unwrap(), RuntimeCommand::StrategyStartStop { request_uid, is_start }
                if request_uid == uid && is_start == expected_start));
        }
        client.strategies().sync_local_strategies(Vec::new()).unwrap();
        client.strategies().sync_local_strategies_and_apply_to_orders(Vec::new()).unwrap();
        client.strategies().sync_local_strategies(Vec::new()).unwrap();
        for expected in [false, true, false] {
            let RuntimeCommand::StrategySnapshotBatch(rows, apply_to_orders) = rx.try_recv().unwrap() else {
                panic!("strategy submission");
            };
            assert!(rows.is_empty());
            assert_eq!(apply_to_orders, expected);
        }
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn disconnect_wait_finished_interrupts_startup_wait() {
        let cfg = ClientConfig::new("127.0.0.1", 9, [0; 16], [0; 16])
            .with_application(0x827C_928F_5108_15CF, "MoonProto SDK tests").without_ntp();
        let client = MoonClient::connect(
            cfg,
            ConnectConfig::new(InitConfig::default()).with_connect_timeout(Duration::from_secs(30)),
        )
        .expect("runtime should start");

        let started = Instant::now();
        client.disconnect().expect("shutdown should be queued");
        client.wait_finished().expect("runtime should exit");
        assert_eq!(client.startup_status().state, StartupState::Disconnected);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "shutdown waited for startup timeout instead of interrupting it: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn wait_finished_releases_internal_snapshot_but_not_user_arc() {
        let cfg = ClientConfig::new("127.0.0.1", 9, [0; 16], [0; 16])
            .with_application(0x827C_928F_5108_15CF, "MoonProto SDK tests").without_ntp();
        let client = MoonClient::connect(
            cfg,
            ConnectConfig::new(InitConfig::default()).with_connect_timeout(Duration::from_secs(30)),
        )
        .expect("runtime should start");
        let state = Arc::new(crate::events::EventDispatcher::new().snapshot());
        *client.snapshot.write() = Some(MoonClientSnapshot::new(1, Arc::clone(&state)));
        let user_snapshot = client.snapshot().expect("test snapshot");

        client.disconnect().expect("shutdown should be queued");
        client.wait_finished().expect("runtime should exit");

        assert!(client.snapshot().is_none());
        assert!(Arc::ptr_eq(&state, &user_snapshot));
    }

    #[test]
    fn connect_blocking_returns_error_on_failed_startup() {
        let cfg = ClientConfig::new("127.0.0.1", 9, [0; 16], [0; 16])
            .with_application(0x827C_928F_5108_15CF, "MoonProto SDK tests").without_ntp();
        let started = Instant::now();
        let result = MoonClient::connect_blocking(
            cfg,
            ConnectConfig::new(InitConfig::default())
                .with_connect_timeout(Duration::from_millis(50)),
            Duration::from_secs(5),
        );
        assert!(
            result.is_err(),
            "connect_blocking must surface startup failure instead of returning Ready"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "connect_blocking should return on ConnectFailed via the ready channel well \
             before the outer timeout: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn connect_with_sink_delivers_lifecycle_without_default_queue() {
        let cfg = ClientConfig::new("127.0.0.1", 9, [0; 16], [0; 16])
            .with_application(0x827C_928F_5108_15CF, "MoonProto SDK tests").without_ntp();
        let (tx, rx) = mpsc::channel();
        let tx = Arc::new(Mutex::new(tx));
        let sink = MoonEventSink::callback(move |event| {
            if let MoonClientEvent::Lifecycle(event) = event {
                let _ = tx.lock().send(event);
            }
        });

        let client = MoonClient::connect_with_sink(
            cfg,
            ConnectConfig::new(InitConfig::default())
                .with_connect_timeout(Duration::from_millis(50)),
            sink,
        )
        .expect("runtime should start");

        assert!(
            client.drain_lifecycle_events().is_empty(),
            "connect_with_sink must not secretly install the default queue adapter"
        );

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut saw_connect_failed = false;
        while Instant::now() < deadline {
            match rx.recv_timeout(Duration::from_millis(50)) {
                Ok(LifecycleEvent::ConnectFailed { .. }) => {
                    saw_connect_failed = true;
                    break;
                }
                Ok(_) => {}
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        assert!(
            saw_connect_failed,
            "callback sink should receive ConnectFailed from unreachable test endpoint"
        );
        assert_eq!(client.startup_status().state, StartupState::Failed);

        client.disconnect().expect("shutdown should be queued");
        client.wait_finished().expect("runtime should exit");
    }
}

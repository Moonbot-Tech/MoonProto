//! Runtime command intake: draining the command channel, dispatching each
//! [`RuntimeCommand`], and scheduling the async Engine API requests whose
//! pending state lives in [`super::pending`].

use super::*;

pub(super) const TRANSFER_ASSETS_REFRESH_INTERVAL: Duration = Duration::from_secs(5);
const STRATEGY_EDIT_CONFIRMATION_TIMEOUT: Duration = Duration::from_secs(45);

fn reject_stop_loss(uid: u64, price: f64, reply: mpsc::Sender<crate::StopLossResult>) {
    let _ = reply.send(crate::StopLossResult {
        order_uid: uid, previous: None, requested_price: price,
        outcome: crate::StopLossOutcome::Rejected("client is not ready"),
    });
}

pub(super) fn engine_pending_deadline() -> Instant {
    Instant::now() + Duration::from_millis(crate::api_pending::DEFAULT_PENDING_TIMEOUT_MS as u64)
}

pub(super) fn drain_commands(
    client: &mut Client,
    dispatcher: &mut crate::events::EventDispatcher,
    rx: &RuntimeReceiver,
    pending: &mut RuntimePending,
) -> (bool, bool) {
    let mut changed = false;
    loop {
        match rx.try_recv() {
            Ok(RuntimeCommand::Stop) | Err(mpsc::TryRecvError::Disconnected) => {
                return (true, changed);
            }
            Ok(cmd) => {
                changed |= handle_command_profiled(client, dispatcher, cmd, pending);
            }
            Err(mpsc::TryRecvError::Empty) => return (false, changed),
        }
    }
}

pub(super) fn drain_commands_during_startup(
    rx: &RuntimeReceiver,
    deferred: &mut VecDeque<RuntimeCommand>,
) -> (bool, bool) {
    loop {
        match rx.try_recv() {
            Ok(RuntimeCommand::Stop) | Err(mpsc::TryRecvError::Disconnected) => {
                return (true, false);
            }
            Ok(RuntimeCommand::GuardedOrder { reply, .. }) => {
                let _ = reply.send(false);
            }
            Ok(RuntimeCommand::StopLoss { uid, price, reply }) => {
                reject_stop_loss(uid, price, reply);
            }
            Ok(cmd) => deferred.push_back(cmd),
            Err(mpsc::TryRecvError::Empty) => return (false, false),
        }
    }
}

pub(super) fn drain_deferred_and_live_commands(
    client: &mut Client,
    dispatcher: &mut crate::events::EventDispatcher,
    rx: &RuntimeReceiver,
    pending: &mut RuntimePending,
    deferred: &mut VecDeque<RuntimeCommand>,
) -> (bool, bool) {
    let mut changed = false;
    while let Some(cmd) = deferred.pop_front() {
        match cmd {
            RuntimeCommand::Stop => return (true, changed),
            cmd => changed |= handle_command_profiled(client, dispatcher, cmd, pending),
        }
    }
    let (stop, live_changed) = drain_commands(client, dispatcher, rx, pending);
    (stop, changed || live_changed)
}

fn handle_command_profiled(
    client: &mut Client,
    dispatcher: &mut crate::events::EventDispatcher,
    cmd: RuntimeCommand,
    pending: &mut RuntimePending,
) -> bool {
    #[cfg(any(test, feature = "diagnostics"))]
    let (kind, payload_len) = cmd.profile_source();
    #[cfg(any(test, feature = "diagnostics"))]
    let start = crate::client::thread_cpu::ProfileTimer::start();
    let changed = handle_command(client, dispatcher, cmd, pending);
    #[cfg(any(test, feature = "diagnostics"))]
    client
        .metrics
        .protocol_metrics
        .record_profile_phase_labeled(
            ProfilePhase::RuntimeCommandDispatch,
            start.elapsed(),
            crate::client::metrics::RUNTIME_PROFILE_CMD,
            kind,
            payload_len,
        );
    changed
}

pub(super) fn handle_command(
    client: &mut Client,
    dispatcher: &mut crate::events::EventDispatcher,
    cmd: RuntimeCommand,
    pending: &mut RuntimePending,
) -> bool {
    match cmd {
        RuntimeCommand::StopLoss { uid, price, reply } => {
            if !client.domain_ready_for_typed_send() {
                reject_stop_loss(uid, price, reply);
                return false;
            }
            let Some((action_id, payload)) = dispatcher.orders.begin_stop_loss(uid, price, reply, Instant::now()) else { return false };
            if !client.send_order_command_at(action_id, payload) {
                dispatcher.orders.finish_stop_loss(uid, crate::StopLossOutcome::Unknown("stop command could not be dispatched"));
            }
            false
        }
        RuntimeCommand::StrategyHistory { request, reply } => {
            dispatcher.strategy_history.begin(request, reply, Instant::now());
            if !client.send_strategy_history_request(request) {
                dispatcher.strategy_history.fail(request.uid, crate::StrategyHistoryError::Unavailable);
            }
            false
        }
        RuntimeCommand::ReportChart { uid, report_uid, sections, reply } => {
            dispatcher.report_charts.begin(uid, report_uid, reply, Instant::now());
            if !client.send_trade(crate::commands::report_chart::build_request(uid, report_uid, sections)) {
                dispatcher.report_charts.fail(uid, crate::ReportChartError::Interrupted);
            }
            false
        }
        RuntimeCommand::Stop => false,
        RuntimeCommand::SubscribeOrderBook(name) => {
            client.subscribe_orderbook(&name);
            false
        }
        RuntimeCommand::SubscribeOrderBooks(names) => {
            client.subscribe_orderbooks(names);
            false
        }
        RuntimeCommand::UnsubscribeOrderBook(name) => {
            client.unsubscribe_orderbook(&name);
            false
        }
        RuntimeCommand::UnsubscribeOrderBooks(names) => {
            client.unsubscribe_orderbooks(names);
            false
        }
        RuntimeCommand::UnsubscribeAllOrderBooks => {
            client.unsubscribe_all_orderbooks();
            false
        }
        RuntimeCommand::SubscribeAllTrades(want_mm) => {
            client.subscribe_all_trades(want_mm);
            sync_runtime_trade_storage_scope(client, dispatcher);
            schedule_auto_candles_snapshot(client, pending);
            false
        }
        RuntimeCommand::SubscribeTradesFor { want_mm, markets } => {
            client.subscribe_trades_for(want_mm, markets);
            update_trade_scope(client, dispatcher, pending);
            false
        }
        #[cfg(feature = "trade-feed")]
        RuntimeCommand::SubscribeFeed(feed) => {
            client.sender_internal().subscribe_feed(feed);
            update_trade_scope(client, dispatcher, pending);
            false
        }
        #[cfg(feature = "trade-feed")]
        RuntimeCommand::TradeCharts(charts) => {
            client.sender_internal().set_trade_charts(charts);
            update_trade_scope(client, dispatcher, pending);
            false
        }
        RuntimeCommand::UnsubscribeAllTrades => {
            client.unsubscribe_all_trades();
            clear_auto_candles_pending(client, pending);
            pending.auto_candles_scope = None;
            sync_runtime_trade_storage_scope(client, dispatcher);
            cancel_unselected_market_history(client, dispatcher, pending);
            false
        }
        RuntimeCommand::SubscribeCandles { markets, kind } => {
            client.subscribe_candles(markets, kind);
            false
        }
        RuntimeCommand::UnsubscribeCandles(markets) => {
            client.unsubscribe_candles(markets);
            false
        }
        RuntimeCommand::SetDeltasByTrades(enabled) => {
            dispatcher.set_deltas_by_trades(enabled);
            false
        }
        RuntimeCommand::SetFullMarkets(names) => {
            client.subscriptions.subscription_registry.lock().full_markets = names.clone();
            dispatcher.set_full_markets(names);
            false
        }
        RuntimeCommand::MarketStatsRefresh(payload) => {
            client.send_typed_domain_cmd(payload, Command::API);
            false
        }
        RuntimeCommand::BalanceRefresh => {
            client.balance_request_refresh();
            false
        }
        RuntimeCommand::AccountHedgeModeRefresh => {
            schedule_account_refresh(
                client,
                &mut pending.account_refreshes,
                PendingAccountRefreshKind::HedgeMode,
                crate::commands::engine_request::query_hedge_mode(),
            );
            false
        }
        RuntimeCommand::AccountApiExpirationRefresh => {
            schedule_account_refresh(
                client,
                &mut pending.account_refreshes,
                PendingAccountRefreshKind::ApiExpiration,
                crate::commands::engine_request::check_api_expiration_time(),
            );
            false
        }
        RuntimeCommand::OrderSnapshotRefresh => {
            client.request_orders_snapshot();
            false
        }
        RuntimeCommand::TransferAssetsRefresh => {
            schedule_transfer_assets_refresh(client, pending);
            false
        }
        RuntimeCommand::TransferAssetsRefreshKind(kind) => {
            schedule_transfer_assets_refresh_kind(client, &mut pending.transfer_assets, kind, None);
            false
        }
        RuntimeCommand::SetExcludeBlacklistedMarketsFromExchangeDelta(exclude) => dispatcher
            .markets
            .set_exclude_blacklisted_markets_from_exchange_delta(exclude),
        RuntimeCommand::EngineAction {
            kind,
            ticket,
            payload,
        } => {
            if kind == crate::events::EngineActionKind::RequestStrategiesSnapshot {
                if let Some(i) = pending.engine_actions.iter().position(|p| p.kind == kind) {
                    let old = pending.engine_actions.swap_remove(i);
                    remove_api_pending(&client.pending_api.api_pending, old.ticket.request_uid);
                    dispatcher.queue_engine_action_disconnected(
                        old.kind, old.ticket.request_uid, old.ticket.method, "Superseded by a new snapshot request",
                    );
                }
            }
            schedule_engine_action(client, &mut pending.engine_actions, kind, ticket, payload);
            false
        }
        RuntimeCommand::CoinCardCandles { ticket, payload } => {
            schedule_coin_card_candles(client, &mut pending.coin_card_candles, ticket, payload);
            false
        }
        RuntimeCommand::MarketHistory(ticket, method) => {
            schedule_market_history(client, dispatcher, &mut pending.market_history, ticket, method);
            false
        }
        RuntimeCommand::Backtest { payload, deadline, reply } => {
            let rx = if client.identity.capabilities & crate::commands::backtest::CAPABILITY == 0 {
                Err(crate::BacktestError::Unsupported)
            } else if let Some(timeout) = deadline.checked_duration_since(Instant::now()) {
                let uid = engine_request_uid(&payload).expect("built by backtest::request");
                let rx = client.pending_api.api_pending.register_with_timeout(uid, timeout);
                if !client.send_typed_domain_cmd(payload, Command::API) {
                    client.pending_api.api_pending.remove(uid);
                }
                Ok(rx)
            } else {
                Err(crate::BacktestError::TimedOut)
            };
            let _ = reply.send(rx);
            false
        }
        RuntimeCommand::Ui(cmd) => handle_ui_command(client, dispatcher, cmd),
        RuntimeCommand::Strat(cmd) => {
            handle_strat_command(client, cmd);
            false
        }
        RuntimeCommand::StrategySnapshotBatch(strategies, apply_to_orders) => {
            handle_strategy_snapshot_batch(client, dispatcher, Some(strategies), None, apply_to_orders)
        }
        RuntimeCommand::StrategyFolders { strategies, paths } => {
            handle_strategy_snapshot_batch(client, dispatcher, strategies, Some(paths), false)
        }
        RuntimeCommand::StrategySetChecked {
            strategy_id,
            checked,
        } => dispatcher.set_strategy_checked(strategy_id, checked),
        RuntimeCommand::StrategySendCheckedDelta => {
            dispatcher.send_strategy_checked_delta(client);
            false
        }
        RuntimeCommand::StrategyStartStop { request_uid, is_start } => {
            dispatcher.ui_strat_start_stop_v2(client, request_uid, is_start);
            false
        }
        RuntimeCommand::ReportSchemaRefresh => {
            client.request_report_schema_at(client.now_ms());
            false
        }
        RuntimeCommand::ReportSync {
            ticket,
            request,
            expected_epoch,
        } => {
            client.set_report_sync_intent(request, expected_epoch);
            let can_send = matches!(client.auth_status, crate::client::AuthStatus::AuthDone)
                && client.subscriptions.domain_ready
                && client.server_token != 0;
            if !can_send {
                dispatcher.defer_report_sync_until_schema(ticket, request, expected_epoch);
                return false;
            }
            if dispatcher.report_schema().is_some() && client.report_schema_is_current() {
                let request_uid = dispatcher.begin_report_sync(ticket, request, expected_epoch);
                client.send_report_sync_at(request_uid, request, client.now_ms());
            } else {
                dispatcher.defer_report_sync_until_schema(ticket, request, expected_epoch);
                client.request_report_schema_at(client.now_ms());
            }
            false
        }
        RuntimeCommand::ReportPageApplied(page) => {
            if !client.report_page_is_waiting_apply(page.request_uid) {
                log::warn!(
                    target: "moonproto::reports",
                    "ignored report page acknowledgement outside the active apply barrier: sync={} request={}",
                    page.ticket.sync_id,
                    page.request_uid
                );
                return false;
            }
            match dispatcher.report_page_applied(&page) {
                crate::state::ReportPageApplyAction::SendNext {
                    request_uid,
                    request,
                    expected_epoch,
                } => {
                    if client.finish_report_page_apply(page.request_uid, None) {
                        client.set_report_sync_intent(request, expected_epoch);
                        if client.report_schema_is_current() {
                            client.send_report_sync_at(request_uid, request, client.now_ms());
                        } else {
                            client.request_report_schema_at(client.now_ms());
                        }
                    }
                }
                crate::state::ReportPageApplyAction::Complete {
                    received_request_uid,
                    durable_request,
                    epoch,
                } => {
                    client.finish_report_page_apply(
                        received_request_uid,
                        Some((durable_request, epoch)),
                    );
                }
                crate::state::ReportPageApplyAction::Ignored => {
                    log::warn!(
                        target: "moonproto::reports",
                        "ignored stale or mismatched report page acknowledgement: sync={} request={}",
                        page.ticket.sync_id,
                        page.request_uid
                    );
                }
            }
            false
        }
        RuntimeCommand::ReportAliveMap { ticket, request } => {
            let request_uid = dispatcher.begin_report_alive_map(ticket, request);
            if matches!(client.auth_status, crate::client::AuthStatus::AuthDone)
                && client.subscriptions.domain_ready
                && client.server_token != 0
            {
                client.send_report_alive_map_at(request_uid, request, client.now_ms());
            }
            false
        }
        RuntimeCommand::ReportTraces(ticket) => {
            dispatcher.request_report_traces(client, ticket);
            false
        }
        RuntimeCommand::OrderLines(ticket) => {
            dispatcher.request_order_lines(client, ticket);
            false
        }
        RuntimeCommand::ReportCheckOpenRows(rec_ids) => {
            client.set_report_open_rows_intent(Arc::clone(&rec_ids));
            if rec_ids.is_empty() {
                dispatcher.clear_report_open_rows_check();
                return false;
            }
            let can_send = matches!(client.auth_status, crate::client::AuthStatus::AuthDone)
                && client.subscriptions.domain_ready
                && client.server_token != 0;
            if !can_send
                || dispatcher.report_schema().is_none()
                || !client.report_schema_is_current()
            {
                dispatcher.defer_report_open_rows_check_until_schema(rec_ids);
                if can_send {
                    client.request_report_schema_at(client.now_ms());
                }
                return false;
            }
            dispatcher.begin_report_open_rows_check(Arc::clone(&rec_ids));
            client.send_report_open_rows_check_at(&rec_ids, client.now_ms());
            false
        }
        RuntimeCommand::ReportSetRowsDeleted(batches) => {
            for change in batches.iter() {
                client.send_report_set_rows_deleted(change);
            }
            false
        }
        #[cfg(any(test, feature = "diagnostics"))]
        RuntimeCommand::DebugOutgoingBlackhole(enabled) => {
            client.debug_set_outgoing_blackhole(enabled);
            false
        }
        #[cfg(any(test, feature = "diagnostics"))]
        RuntimeCommand::DebugSendTradesSubscription(subscribe) => {
            let payload = if subscribe {
                crate::commands::engine_request::subscribe_all_trades(
                    false,
                    client.cfg.trade_aggregation_limit(),
                )
            } else {
                crate::commands::engine_request::unsubscribe_all_trades()
            };
            client.send_api_request(&payload);
            false
        }
        #[cfg(any(test, feature = "diagnostics"))]
        RuntimeCommand::DebugResetErrEmuDiagnostics => {
            client.reset_err_emu_diagnostics();
            false
        }
        #[cfg(any(test, feature = "diagnostics"))]
        RuntimeCommand::DiagFillMarketHistoryToCapacity {
            market_name,
            now_time,
            span_ms,
            reply,
        } => {
            let filled =
                dispatcher.diag_fill_market_history_to_capacity(&market_name, now_time, span_ms);
            let _ = reply.send(filled);
            false
        }
        RuntimeCommand::OrderAction(kind) => {
            let result = handle_order_action(client, dispatcher, &kind);
            if !result {
                queue_order_action_rejected(dispatcher, &kind);
            }
            result
        }
        RuntimeCommand::GuardedOrder { guard, action, reply } => {
            let current = dispatcher.orders().get(guard.uid()).is_some_and(|order| guard.matches(order));
            let result = current && match action {
                GuardedOrderAction::Move(price) => client.replace_order(dispatcher.orders_mut(), guard.uid().into(), price),
                GuardedOrderAction::Cancel => client.cancel_order(dispatcher.orders_mut(), guard.uid().into(), false),
                GuardedOrderAction::Panic(enabled) => client.turn_tracked_order_panic_sell(dispatcher.orders_mut(), guard.uid(), enabled),
            };
            let _ = reply.send(result);
            result
        }
        RuntimeCommand::TradeAction(kind) => match handle_trade_action(client, dispatcher, kind) {
            Ok(changed) => changed,
            Err(err) => {
                log::warn!(target: "moonproto::active_runtime", "trade intent rejected: {err}");
                false
            }
        },
    }
}

fn update_trade_scope(client: &mut Client, dispatcher: &mut crate::events::EventDispatcher, pending: &mut RuntimePending) {
    sync_runtime_trade_storage_scope(client, dispatcher);
    cancel_unselected_market_history(client, dispatcher, pending);
    schedule_auto_candles_snapshot(client, pending);
}

pub(super) fn schedule_auto_candles_snapshot(client: &mut Client, pending: &mut RuntimePending) {
    if client.cfg.market_history.is_compact() {
        return;
    }
    let Some(intent) = client.trade_storage_intent() else {
        return;
    };
    let scope = intent.scope;
    if !pending.auto_candles_scope.as_ref().is_some_and(|previous| previous.same_candles(&scope)) {
        clear_auto_candles_pending(client, pending);
        pending.auto_candles_scope = Some(scope);
    }
    #[cfg(feature = "trade-feed")]
    if let Some(crate::state::TradeStorageScope::Feed(feed)) = pending.auto_candles_scope.as_deref() {
        if !feed.needs_candles() {
            pending.auto_candles_scope = None;
            return;
        }
    }
    request_auto_candles_if_due(client, pending);
}

pub(super) fn request_auto_candles_if_due(client: &mut Client, pending: &mut RuntimePending) {
    if pending.auto_candles_requested || !client.domain_ready_for_typed_send()
        || pending.candles_retry.as_ref().is_some_and(|retry| Instant::now() < retry.at)
    {
        return;
    }
    let (uid, rx, progress) = client.api_request_candles_data_async_registered();
    pending.auto_candles_requested = true;
    pending.auto_candles.push(PendingAutoCandles {
        uid,
        deadline: chunk_idle_deadline(),
        seen_progress: progress.generation(),
        progress,
        rx,
    });
}

fn schedule_market_history(
    client: &mut Client,
    dispatcher: &mut crate::events::EventDispatcher,
    pending: &mut Vec<PendingMarketHistory>,
    ticket: crate::state::MarketHistoryTicket,
    method: EngineMethod,
) {
    // Validate owned state, not an asynchronously published reader snapshot.
    if !client.trade_storage_intent().is_some_and(|intent| intent.scope.chart(&ticket.market)) {
        dispatcher.queue_market_history_event(crate::state::MarketHistoryEvent::Failed {
            ticket,
            error: "market is outside the retained trades scope".to_string(),
        });
        return;
    }
    let (uid, rx, progress) =
        client.api_request_market_history_async_registered(&ticket.market, method, ticket.wants_heatmap());
    pending.push(PendingMarketHistory {
        ticket,
        method,
        uid,
        deadline: chunk_idle_deadline(),
        seen_progress: progress.generation(),
        progress,
        rx,
    });
}

fn cancel_unselected_market_history(
    client: &mut Client,
    dispatcher: &mut crate::events::EventDispatcher,
    pending: &mut RuntimePending,
) {
    let intent = client.trade_storage_intent();
    let mut keep = |ticket: &crate::state::MarketHistoryTicket| {
        if intent.as_ref().is_some_and(|intent| intent.scope.chart(&ticket.market)) {
            return true;
        }
        dispatcher.queue_market_history_event(crate::state::MarketHistoryEvent::Failed {
            ticket: ticket.clone(),
            error: "chart request cancelled: market was removed from retained trades".to_string(),
        });
        false
    };
    pending.market_history.retain(|item| {
        if keep(&item.ticket) {
            true
        } else {
            client.pending_api.pending_market_history.remove(&item.uid);
            false
        }
    });
    pending.market_history_apply.retain(|item| keep(&item.ticket));
}

fn schedule_transfer_assets_refresh(client: &mut Client, pending: &mut RuntimePending) {
    schedule_transfer_assets_refresh_at(client, pending, Instant::now());
}

pub(super) fn schedule_transfer_assets_refresh_at(
    client: &mut Client,
    pending: &mut RuntimePending,
    now: Instant,
) -> bool {
    if pending
        .next_transfer_assets_refresh_at
        .is_some_and(|next| now < next)
    {
        return false;
    }
    pending.next_transfer_assets_refresh_at = Some(now + TRANSFER_ASSETS_REFRESH_INTERVAL);
    pending.next_transfer_assets_batch_id =
        pending.next_transfer_assets_batch_id.wrapping_add(1).max(1);
    let batch_id = pending.next_transfer_assets_batch_id;
    pending
        .transfer_assets_batches
        .push(PendingTransferAssetsBatch {
            id: batch_id,
            remaining: crate::state::ExchangeKind::ALL.len(),
            updated: 0,
            failed: 0,
        });
    for kind in crate::state::ExchangeKind::ALL {
        schedule_transfer_assets_refresh_kind(
            client,
            &mut pending.transfer_assets,
            kind,
            Some(batch_id),
        );
    }
    true
}

fn schedule_transfer_assets_refresh_kind(
    client: &mut Client,
    pending: &mut Vec<PendingTransferAssets>,
    kind: crate::state::ExchangeKind,
    batch_id: Option<u64>,
) {
    let payload = crate::commands::engine_request::update_transfer_assets(kind.to_byte());
    let request_uid = engine_request_uid(&payload);
    let rx = client.send_api_request_async(&payload);
    pending.push(PendingTransferAssets {
        kind,
        batch_id,
        request_uid,
        deadline: engine_pending_deadline(),
        rx,
    });
}

fn schedule_engine_action(
    client: &mut Client,
    pending: &mut Vec<PendingEngineAction>,
    kind: crate::events::EngineActionKind,
    ticket: super::super::EngineActionTicket,
    payload: Vec<u8>,
) {
    let rx = client.send_api_request_async(&payload);
    pending.push(PendingEngineAction {
        kind,
        ticket,
        peer_app_token: client.peer_app_token,
        deadline: engine_pending_deadline(),
        rx,
    });
}

fn schedule_coin_card_candles(
    client: &mut Client,
    pending: &mut Vec<PendingCoinCardCandles>,
    ticket: super::super::CoinCardCandlesTicket,
    payload: Vec<u8>,
) {
    let rx = client.send_api_request_async(&payload);
    pending.push(PendingCoinCardCandles {
        ticket,
        deadline: engine_pending_deadline(),
        rx,
    });
}

fn schedule_account_refresh(
    client: &mut Client,
    pending: &mut Vec<PendingAccountRefresh>,
    kind: PendingAccountRefreshKind,
    payload: Vec<u8>,
) {
    let request_uid = engine_request_uid(&payload);
    let rx = client.send_api_request_async(&payload);
    pending.push(PendingAccountRefresh {
        kind,
        request_uid,
        deadline: engine_pending_deadline(),
        rx,
    });
}

pub(super) fn sync_runtime_trade_storage_scope(
    client: &Client,
    dispatcher: &mut crate::events::EventDispatcher,
) {
    let intent = client.trade_storage_intent();
    dispatcher.set_trade_storage_intent(intent.as_ref(), crate::client::delphi_now_raw());
}

fn handle_ui_command(
    client: &mut Client,
    dispatcher: &mut crate::events::EventDispatcher,
    cmd: UiRuntimeCommand,
) -> bool {
    match cmd {
        UiRuntimeCommand::CheckTestUpdate => {
            client.send_typed_domain_cmd(crate::commands::ui::build_check_test_update(rand::random()), Command::UI);
            false
        }
        UiRuntimeCommand::CoreRestart { uid } => {
            client.send_typed_domain_cmd(crate::commands::ui::build_core_restart(uid), Command::UI);
            false
        }
        UiRuntimeCommand::SettingsRequest => {
            client.ui_settings_request();
            false
        }
        UiRuntimeCommand::MmSubscribe(subscribe) => {
            client.ui_mm_subscribe(subscribe);
            sync_runtime_trade_storage_scope(client, dispatcher);
            false
        }
        UiRuntimeCommand::LogsSubscribe(subscribe) => {
            client.set_logs_subscription(subscribe);
            false
        }
        UiRuntimeCommand::SharedConfigRequest => {
            client.ui_shared_config_request();
            false
        }
        UiRuntimeCommand::SendSharedConfig(data) => {
            client.ui_send_shared_config(&data);
            false
        }
        UiRuntimeCommand::SendSettings(settings) => {
            client.ui_send_settings(&settings);
            false
        }
        UiRuntimeCommand::UpdateVersion {
            version_name,
            is_release,
        } => {
            client.ui_update_version(&version_name, is_release);
            false
        }
        UiRuntimeCommand::LinuxUpdate { uid, action, revision } => {
            client.ui_linux_update(uid, action, revision);
            false
        }
        UiRuntimeCommand::CoreUpdate { uid, version_name, is_release } => {
            client.ui_core_update(uid, &version_name, is_release);
            false
        }
        UiRuntimeCommand::DownloadSettingsSnapshot(path) => {
            dispatcher.start_settings_snapshot(path);
            false
        }
        UiRuntimeCommand::ChangeKey(mut payload) => {
            client.send_typed_domain_cmd(std::mem::take(&mut *payload), crate::protocol::Command::UI);
            false
        }
        UiRuntimeCommand::SwitchDex(dex_name) => {
            client.ui_switch_dex(&dex_name);
            false
        }
        UiRuntimeCommand::SwitchSpot(spot) => {
            client.ui_switch_spot(spot.to_byte());
            false
        }
        UiRuntimeCommand::LevManage(cmd) => {
            client.ui_lev_manage(&cmd);
            false
        }
        UiRuntimeCommand::EmuTrades {
            market_index,
            base_time,
            points,
        } => {
            client.ui_emu_trades(market_index, base_time, &points);
            false
        }
        UiRuntimeCommand::TriggerManage {
            action,
            all_markets,
            markets,
            keys,
        } => {
            client.ui_trigger_manage(action, all_markets, &markets, &keys);
            false
        }
        UiRuntimeCommand::ResetSession { market_name, clear_hourly } => {
            client.ui_reset_session(&market_name, clear_hourly);
            false
        }
        UiRuntimeCommand::ResetProfit(kind) => {
            client.ui_reset_profit(kind);
            false
        }
        UiRuntimeCommand::ArbActivateNotify(valid_days) => {
            client.ui_arb_activate_notify(valid_days);
            false
        }
        UiRuntimeCommand::AlertObject(cmd) => {
            client.ui_alert_object(&cmd);
            false
        }
        UiRuntimeCommand::AlertSnapshotRequest => {
            client.ui_alert_snapshot_request();
            false
        }
        UiRuntimeCommand::ChartTextState(cmd) => {
            let changed = dispatcher.chart_text.set_visible_market(&cmd);
            client.ui_chart_text_state(&cmd);
            changed
        }
        UiRuntimeCommand::OrdersHistoryRequest(market_name) => {
            client.ui_orders_history_request(&market_name);
            false
        }
        UiRuntimeCommand::RestartNow => {
            client.ui_restart_now();
            false
        }
        UiRuntimeCommand::Shutdown => {
            client.ui_shutdown();
            false
        }
        UiRuntimeCommand::ProblemsClear => {
            client.ui_problems_clear();
            false
        }
        UiRuntimeCommand::ServiceSettings { id, uid, json } => {
            client.ui_service_settings(id, uid, &json);
            false
        }
        UiRuntimeCommand::Telegram(action) => {
            client.ui_telegram(&action);
            false
        }
        UiRuntimeCommand::ProblemsTest(text) => {
            client.ui_problems_test(&text);
            false
        }
        UiRuntimeCommand::KernelLicenseStateRequest => {
            client.ui_kernel_license_state_request(0);
            false
        }
        UiRuntimeCommand::AutoDetect(active) => {
            client.ui_auto_detect(active);
            false
        }
        UiRuntimeCommand::MoonStream(enabled) => {
            client.ui_moon_stream(enabled);
            false
        }
    }
}

fn handle_strat_command(client: &mut Client, cmd: StratRuntimeCommand) {
    match cmd {
        StratRuntimeCommand::SellPriceUpdate {
            strategy_id,
            sell_price,
        } => client.strat_sell_price_update(strategy_id, sell_price),
        StratRuntimeCommand::Delete {
            strategy_id,
            folder_path,
        } => client.strat_delete(strategy_id, &folder_path),
    }
}

fn handle_strategy_snapshot_batch(
    client: &mut Client,
    dispatcher: &mut crate::events::EventDispatcher,
    strategies: Option<Vec<crate::commands::strategy_serializer::StrategySnapshot>>,
    folder_paths: Option<Vec<String>>,
    apply_to_orders: bool,
) -> bool {
    #[cfg(any(test, feature = "diagnostics"))]
    let strategy_count = strategies.as_ref().map_or(0, Vec::len);
    if strategies.as_ref().is_some_and(|rows| !rows.is_empty())
        && dispatcher.strats().strategy_schema().is_none()
    {
        log::warn!(
            target: "moonproto::active_runtime",
            "strategy snapshot batch ignored: live strategy schema is not available"
        );
        return false;
    }
    let order_changed = strategies
        .as_ref()
        .is_some_and(|rows| !dispatcher.strats().local_order_matches(rows));
    let submitted_at = crate::MoonTime::now();
    if order_changed {
        dispatcher.mark_local_strategies_changed(submitted_at.unix_millis());
    }
    #[cfg(any(test, feature = "diagnostics"))]
    let state_started = crate::client::thread_cpu::ProfileTimer::start();
    let now = Instant::now();
    let edit_outcome = strategies.map_or_else(Default::default, |strategies| {
        dispatcher.stage_local_strategies_owned(
            strategies,
            submitted_at,
            now + STRATEGY_EDIT_CONFIRMATION_TIMEOUT,
        )
    });
    let folders_changed = dispatcher
        .strats
        .stage_local_folders(folder_paths.as_deref(), submitted_at.unix_millis());
    #[cfg(any(test, feature = "diagnostics"))]
    client
        .metrics
        .protocol_metrics
        .record_profile_phase_labeled(
            ProfilePhase::StrategySnapshotState,
            state_started.elapsed(),
            crate::client::metrics::RUNTIME_PROFILE_CMD,
            50,
            strategy_count,
        );
    #[cfg(any(test, feature = "diagnostics"))]
    let serialize_started = crate::client::thread_cpu::ProfileTimer::start();
    let reply = if order_changed || folders_changed {
        dispatcher.local_strategy_snapshot_reply()
    } else {
        dispatcher.local_strategy_diff_reply(&edit_outcome.submitted)
    };
    if !edit_outcome.submitted.is_empty() {
        dispatcher.queue_events([crate::events::Event::Strat(
            crate::state::StratEvent::EditSubmitted {
                strategy_ids: edit_outcome.submitted,
            },
        )]);
    }
    if !edit_outcome.superseded.is_empty() {
        dispatcher.queue_events([crate::events::Event::Strat(
            crate::state::StratEvent::EditSuperseded {
                strategy_ids: edit_outcome.superseded,
            },
        )]);
    }
    if !edit_outcome.resolved.is_empty() {
        dispatcher.queue_events([crate::events::Event::Strat(crate::state::StratEvent::EditResolved { resolutions: edit_outcome.resolved })]);
    }
    let Some(reply) = reply else {
        return true;
    };
    #[cfg(any(test, feature = "diagnostics"))]
    client
        .metrics
        .protocol_metrics
        .record_profile_phase_labeled(
            ProfilePhase::StrategySnapshotSerialize,
            serialize_started.elapsed(),
            crate::client::metrics::RUNTIME_PROFILE_CMD,
            50,
            reply.data.len(),
        );
    #[cfg(any(test, feature = "diagnostics"))]
    let send_started = crate::client::thread_cpu::ProfileTimer::start();
    client.strat_send_snapshot_payload(
        reply.server_epoch,
        reply.client_max_last_date,
        reply.full,
        &reply.data,
        reply.folders_last_modified,
        if apply_to_orders {
            crate::commands::strat::SSF_APPLY_TO_ORDERS
        } else {
            0
        },
    );
    #[cfg(any(test, feature = "diagnostics"))]
    client
        .metrics
        .protocol_metrics
        .record_profile_phase_labeled(
            ProfilePhase::StrategySnapshotSend,
            send_started.elapsed(),
            crate::client::metrics::RUNTIME_PROFILE_CMD,
            50,
            reply.data.len(),
        );
    true
}

fn handle_order_action(
    client: &mut Client,
    dispatcher: &mut crate::events::EventDispatcher,
    kind: &RuntimeCommandKind,
) -> bool {
    match kind {
        RuntimeCommandKind::MoveOrder { target, new_price } => {
            client.replace_order(dispatcher.orders_mut(), *target, *new_price)
        }
        RuntimeCommandKind::CancelOrder { target, force } => {
            client.cancel_order(dispatcher.orders_mut(), *target, *force)
        }
        RuntimeCommandKind::UpdateStops { uid, stops } => {
            client.update_tracked_order_stops(dispatcher.orders_mut(), *uid, stops)
        }
        RuntimeCommandKind::UpdateVStop { uid, params } => client.update_tracked_order_vstop(
            dispatcher.orders_mut(),
            *uid,
            params.enabled,
            params.fixed,
            params.level,
            params.volume,
        ),
        RuntimeCommandKind::SetImmune { items } => {
            client.set_immune(dispatcher.orders_mut(), items)
        }
        RuntimeCommandKind::TurnOrderPanicSell { uid, turn_on } => {
            client.turn_tracked_order_panic_sell(dispatcher.orders_mut(), *uid, *turn_on)
        }
        RuntimeCommandKind::RequestOrderStatus { uid } => client.request_tracked_order_status(*uid),
        RuntimeCommandKind::SwitchPanicSellByMarket {
            market_name,
            turn_on,
        } => client.switch_panic_sell_by_market(dispatcher.orders_mut(), market_name, *turn_on),
    }
}

fn queue_order_action_rejected(
    dispatcher: &mut crate::events::EventDispatcher,
    kind: &RuntimeCommandKind,
) {
    #[cfg(not(any(test, feature = "diagnostics")))]
    {
        let _ = (dispatcher, kind);
    }
    #[cfg(any(test, feature = "diagnostics"))]
    {
        let uid = match kind {
            RuntimeCommandKind::MoveOrder { target, .. }
            | RuntimeCommandKind::CancelOrder { target, .. } => Some(target.uid()),
            RuntimeCommandKind::UpdateStops { uid, .. }
            | RuntimeCommandKind::UpdateVStop { uid, .. }
            | RuntimeCommandKind::TurnOrderPanicSell { uid, .. }
            | RuntimeCommandKind::RequestOrderStatus { uid } => Some(*uid),
            RuntimeCommandKind::SetImmune { .. }
            | RuntimeCommandKind::SwitchPanicSellByMarket { .. } => None,
        };
        if let Some(uid) = uid {
            dispatcher.queue_events([crate::events::Event::Order(
                crate::state::OrderEvent::Ignored {
                    uid,
                    reason: crate::state::ApplyResult::NotApplicable,
                },
            )]);
        }
    }
}

fn current_trade_market(dispatcher: &crate::events::EventDispatcher, name: &str, selected: Option<&crate::state::MarketHandle>) -> bool {
    let current = dispatcher.markets.get(name);
    let valid = current.as_ref().is_some_and(|market| market.with(|m| m.is_btc_market)
        && selected.is_none_or(|old| old.same_object(market)));
    if !valid { log::warn!(target: "moonproto::active_runtime", "trade intent rejected: market {name} is no longer current"); }
    valid
}

pub(super) fn handle_trade_action(
    client: &mut Client,
    dispatcher: &mut crate::events::EventDispatcher,
    kind: RuntimeTradeCommandKind,
) -> Result<bool, TradeContextError> {
    match kind {
        RuntimeTradeCommandKind::NewOrder {
            params,
            request_uid,
        } => {
            if !current_trade_market(dispatcher, &params.market, params.selected_market.as_ref()) { return Ok(false); }
            client.new_order(
                request_uid,
                &params.market,
                params.side.is_short(),
                params.price,
                params.strategy_id.unwrap_or(0),
                params.size,
                params.planned_sell_price,
                params.use_market_stop,
                params.stops.map(|mut stops| {
                    // The entire initial block is explicit, including a disabled TP.
                    stops.take_profit_changed = true.into();
                    stops
                }),
            );
            Ok(false)
        }
        RuntimeTradeCommandKind::NewPendingOrder {
            params,
            request_uid,
        } => {
            if !current_trade_market(dispatcher, &params.market, params.selected_market.as_ref()) { return Ok(false); }
            client.new_pending_order(
                request_uid,
                &params.market,
                params.side.is_short(),
                params.trigger_price,
                params.strategy_id.unwrap_or(0),
                params.size,
                params.planned_sell_price,
                params.use_market_stop,
                params.stops.map(|mut stops| {
                    stops.take_profit_changed = true.into();
                    stops
                }),
            );
            Ok(false)
        }
        RuntimeTradeCommandKind::JoinOrders { market_name, side } => {
            client.join_orders(random_nonzero_u64(), &market_name, side.is_short());
            Ok(false)
        }
        RuntimeTradeCommandKind::SplitOrder(params) => {
            client.split_order(
                random_nonzero_u64(),
                params.order.uid(),
                params.parts,
                params.is_strategy_piece(),
                params.sells_strategy_piece(),
            );
            Ok(false)
        }
        RuntimeTradeCommandKind::MoveAllSells {
            market_name,
            params,
        } => {
            client.move_all_sells(dispatcher.orders(), &market_name, params);
            Ok(false)
        }
        RuntimeTradeCommandKind::MoveAllBuys {
            market_name,
            params,
        } => {
            client.move_all_buys(dispatcher.orders(), &market_name, params);
            Ok(false)
        }
        RuntimeTradeCommandKind::ClosePosition(params) => {
            client.do_close_position(
                random_nonzero_u64(),
                &params.market,
                params.uses_market_order(),
            );
            Ok(false)
        }
        RuntimeTradeCommandKind::LimitClosePosition { market_name, side } => {
            client.do_limit_close_position(random_nonzero_u64(), &market_name, side.is_short());
            Ok(false)
        }
        RuntimeTradeCommandKind::SplitPosition { market_name, side } => {
            client.do_split_position(random_nonzero_u64(), &market_name, side.is_short());
            Ok(false)
        }
        RuntimeTradeCommandKind::SellOrder(params) => {
            client.do_sell_order(
                random_nonzero_u64(),
                &params.market,
                params.price,
                params.size,
            );
            Ok(false)
        }
        RuntimeTradeCommandKind::MarketSplitPosition { market_name, side } => {
            client.do_market_split_position(random_nonzero_u64(), &market_name, side.is_short());
            Ok(false)
        }
        RuntimeTradeCommandKind::Penalty { market_name } => {
            let ctx = client.random_trade_ctx()?;
            client.penalty(ctx, &market_name);
            Ok(false)
        }
        RuntimeTradeCommandKind::PanicSellAll => {
            if !client.panic_sell_all(random_nonzero_u64()) {
                return Ok(false);
            }
            Ok(dispatcher.orders_mut().mark_panic_sell_all())
        }
        RuntimeTradeCommandKind::CancelAllBuys => {
            Ok(client.cancel_all_buys(dispatcher.orders_mut(), random_nonzero_u64()))
        }
        RuntimeTradeCommandKind::CancelAllExchangeBuys => {
            client.ui_cancel_all_exchange_buys();
            Ok(false)
        }
    }
}

fn random_nonzero_u64() -> u64 {
    loop {
        let value = rand::random::<u64>();
        if value != 0 {
            return value;
        }
    }
}

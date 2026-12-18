//! Active `MPC_API` response dispatch.
//!
//! Mirrors Delphi `ProcessApiCommand`: unmatched/fire-and-forget responses apply
//! active side effects first. Diagnostics builds may also emit the original
//! raw response; normal application code observes typed state/events instead.
//! Responses consumed by a Delphi-style pending caller are applied by that
//! caller after `SendAndWait`/receiver completion.

use super::{copy_max_leverage_from_markets_list, Event, EventDispatcher};
use crate::commands::candles::{
    parse_candle_timeframe_state_command, parse_candle_update_command, DeepHistoryKind,
};
use crate::commands::engine_api::{
    parse_base_check_response, parse_engine_response, EngineMethod, EngineResponse,
};
use crate::commands::market::parse_markets_indexes_response;
use crate::protocol::Command;
use crate::state::eps::EpsProfile;
use crate::state::markets::MarketLastPriceHistoryInput;
use crate::state::LiveCandleApply;
use crate::state::{MarketHistoryLastPriceBatch, MarketHistoryLastPriceInput, MarketsEvent};

impl EventDispatcher {
    pub(crate) fn apply_startup_state(&mut self, state: crate::commands::engine_api::StartupSnapshot) {
        use crate::commands::strat::StratCommand;
        use crate::commands::ui::UICommand;

        // Unversioned recovery only fills missing states: a live update may
        // overtake this reply. Versioned states use their own revision ordering.
        let settings = &mut self.settings;
        if let Some(state) = state.test_update {
            if let Some(event) = settings.apply(UICommand::TestUpdateState(state)) {
                self.queued_events.extend([Event::Settings(event)]);
            }
        }
        let missing = [
            (settings.runtime_state.is_none(), UICommand::RuntimeState(state.runtime)),
            (settings.kernel_license_state.is_none(), UICommand::KernelLicenseState(state.license)),
            (settings.profit_state.is_none(), UICommand::ProfitState(state.profit)),
            (settings.hyperliquid_requests_left.is_none() && state.hyperliquid.requests_left.is_some(),
                UICommand::HyperliquidRequestLimitState(state.hyperliquid)),
        ];
        for (needed, command) in missing {
            if needed {
                if let Some(event) = settings.apply(command) {
                    self.queued_events.extend([Event::Settings(event)]);
                }
            }
        }
        if state.strategies.active.is_some() || self.strats.strategies_running().is_none() {
            if let Some(event) = self.strats.apply(StratCommand::RuntimeState(state.strategies)) {
                self.queued_events.extend([Event::Strat(event)]);
            }
        }
    }

    pub(super) fn client_new_data_api(
        &mut self,
        payload: &[u8],
        now_ms: i64,
        history_now_time_days: Option<f64>,
        active_ctx: Option<&super::ActiveDispatchContext>,
        out: &mut Vec<Event>,
        parsed_api: Option<Option<EngineResponse>>,
    ) {
        if let Some(cmd) = parse_candle_timeframe_state_command(payload) {
            self.process_candle_timeframe_state_command(cmd, active_ctx, out);
            return;
        }
        if let Some(cmd) = parse_candle_update_command(payload) {
            self.process_candle_update_command(cmd, active_ctx, out);
            return;
        }
        match parsed_api.unwrap_or_else(|| parse_engine_response(payload)) {
            Some(resp) => self.process_api_command(resp, now_ms, history_now_time_days, out),
            None => Self::push_parse_failed(out, Command::API, payload),
        }
    }

    fn process_candle_update_command(
        &mut self,
        cmd: crate::commands::candles::CandleUpdateCommand,
        active_ctx: Option<&super::ActiveDispatchContext>,
        out: &mut Vec<Event>,
    ) {
        let Some(market_name) = self.markets.market_name_by_index(cmd.market_index) else {
            return;
        };
        let market_name = market_name.to_string();
        if let Some(ctx) = active_ctx {
            let registry = ctx.subscription_registry.lock();
            if registry.candle_subs.get(&market_name) != Some(&cmd.kind) {
                return;
            }
        }
        let apply = self
            .coin_card_candles
            .apply_live_update(&market_name, cmd.kind, cmd.candle);
        let (applied_to_history, history_count, history_revision) = match apply {
            LiveCandleApply::Applied { count, revision } => (true, count, revision),
            LiveCandleApply::NoBaseHistory
            | LiveCandleApply::BadCandle
            | LiveCandleApply::LateCandle => (false, 0, 0),
        };
        out.push(Event::LiveCandle(crate::events::LiveCandleEvent {
            market_name,
            kind: cmd.kind,
            candle: cmd.candle,
            applied_to_history,
            history_count,
            history_revision,
        }));
    }

    fn process_candle_timeframe_state_command(
        &mut self,
        cmd: crate::commands::candles::CandleTimeframeStateCommand,
        active_ctx: Option<&super::ActiveDispatchContext>,
        out: &mut Vec<Event>,
    ) {
        let Some(market_name) = self.markets.market_name_by_index(cmd.market_index) else {
            return;
        };
        let last_revision = self
            .candle_tf_revisions
            .entry(cmd.market_index)
            .or_default();
        if cmd.revision <= *last_revision {
            return;
        }
        *last_revision = cmd.revision;

        let Some(ctx) = active_ctx else {
            return;
        };
        let current_kind = {
            let registry = ctx.subscription_registry.lock();
            registry.candle_subs.get(market_name).copied()
        };
        let Some(current_kind) = current_kind else {
            return;
        };
        let kind = if cmd.timeframe < 0 {
            None
        } else {
            DeepHistoryKind::from_byte(cmd.timeframe as u8)
        };
        if cmd.timeframe > DeepHistoryKind::Day1.to_byte() as i8 || kind == Some(current_kind) {
            return;
        }

        let market_name = market_name.to_string();
        self.candle_controls.push((market_name.clone(), kind));
        out.push(Event::CandleTimeframeState(
            crate::events::CandleTimeframeStateEvent {
                market_name,
                kind,
                revision: cmd.revision,
            },
        ));
    }

    /// Active dispatcher counterpart of Delphi `TMoonProtoNetClient.ProcessApiCommand`.
    fn process_api_command(
        &mut self,
        resp: EngineResponse,
        now_ms: i64,
        history_now_time_days: Option<f64>,
        out: &mut Vec<Event>,
    ) {
        if resp.method == EngineMethod::GetMarketsStats {
            let request_uid = resp.request_uid;
            let result = if resp.success {
                self.markets.apply_market_stats_payload(&resp.data).map_err(str::to_owned)
            } else {
                Err(format!("{}: {}", resp.error_code, resp.error_msg))
            };
            out.push(Event::Markets(match result {
                Ok(count) => MarketsEvent::StatsUpdated { request_uid, count },
                Err(message) => MarketsEvent::StatsRefreshFailed { request_uid, message },
            }));
        }
        if resp.success {
            match resp.method {
                EngineMethod::GetMarketsList => {
                    self.apply_get_markets_list_response(&resp, out);
                }
                EngineMethod::UpdateMarketsList => {
                    self.apply_update_markets_list_response(
                        &resp,
                        now_ms,
                        history_now_time_days,
                        out,
                    );
                }
                EngineMethod::GetMarketsIndexes => {
                    if let Some(names) = parse_markets_indexes_response(&resp.data) {
                        let ev = self.markets.apply_markets_indexes(names);
                        out.push(Event::Markets(ev));
                    }
                }
                EngineMethod::CheckBinanceTags => {
                    if let Some(ev) = self.markets.apply_token_tags_payload(&resp.data) {
                        out.push(Event::Markets(ev));
                    }
                }
                EngineMethod::BaseCheck => {
                    let info = parse_base_check_response(&resp.data);
                    self.set_eps_profile(EpsProfile::from_exchange_code(info.exchange_code));
                    self.markets.set_copy_max_leverage_from_markets_list(
                        copy_max_leverage_from_markets_list(&info),
                    );
                    self.markets.set_server_base_currency(
                        info.base_currency_name.as_deref(),
                        info.base_currency_code,
                    );
                }
                _ => {}
            }
        }
        #[cfg(any(test, feature = "diagnostics"))]
        out.push(Event::EngineResponse(resp));
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessApiCommand (emk_GetMarketsList)
    pub(crate) fn apply_get_markets_list_response(
        &mut self,
        resp: &EngineResponse,
        out: &mut Vec<Event>,
    ) -> bool {
        if !resp.success {
            return false;
        }
        // Compact expansion is not an exchange listing and needs no preceding notification.
        if self.kernel_health.extreme_memory_mode == Some(true) && self.markets.market_count() != 0 {
            self.markets.markets_list_refresh_needed = true;
        }
        let Some(ev) = self
            .markets
            .apply_markets_list_payload(&resp.data, resp.ver)
        else {
            return false;
        };
        if let Some(lev) = self.settings.lev_manage.as_ref() {
            self.markets.apply_lev_manage_to_markets(lev);
        }
        out.push(Event::Markets(ev));
        let new_markets = self.markets.take_new_markets_added();
        if !new_markets.is_empty() {
            out.push(Event::Markets(MarketsEvent::NewMarketsAdded {
                names: new_markets,
            }));
        }
        true
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessApiCommand (emk_UpdateMarketsList)
    pub(crate) fn apply_update_markets_list_response(
        &mut self,
        resp: &EngineResponse,
        now_ms: i64,
        history_now_time_days: Option<f64>,
        out: &mut Vec<Event>,
    ) -> bool {
        if !resp.success {
            return false;
        }
        let wants_history = self.market_history.is_some()
            && history_now_time_days.is_some()
            && self.trade_storage_scope.is_some();
        let mut last_price_rows = Vec::new();
        let ev = if wants_history {
            self.markets
                .apply_markets_prices_payload_collecting_last_price_at(
                    &resp.data,
                    self.trade_storage_scope
                        .as_deref()
                        .map(|scope| (scope, &mut last_price_rows)),
                    now_ms,
                )
        } else {
            self.markets
                .apply_markets_prices_payload_collecting_last_price_at(&resp.data, None, now_ms)
        };
        let Some(ev) = ev else {
            return false;
        };
        if wants_history {
            self.queue_last_price_history(history_now_time_days, last_price_rows);
        }
        out.push(Event::Markets(ev));
        true
    }

    // parity: MoonBot MarketsU.pas:TMarket.AddFrom (LastPrice history backfill)
    fn queue_last_price_history(
        &self,
        history_now_time_days: Option<f64>,
        rows: Vec<MarketLastPriceHistoryInput>,
    ) {
        let (Some(handle), Some(now_time)) = (&self.market_history, history_now_time_days) else {
            return;
        };
        if rows.is_empty() {
            return;
        }
        let rows: Vec<MarketHistoryLastPriceInput> = rows
            .into_iter()
            .map(|row| MarketHistoryLastPriceInput {
                market_name: row.market_name,
                current: row.current,
                bid: row.bid,
                ask: row.ask,
                mark_price: row.mark_price,
                mark_price_found: row.mark_price_found,
                is_btc_market: row.is_btc_market,
                is_base_usdt_market: row.is_base_usdt_market,
            })
            .collect();
        handle.send_last_price_batch(MarketHistoryLastPriceBatch { now_time, rows });
    }

    // parity: MoonBot MarketsU.pas:TMarket.AddFrom (LastPrice history backfill)
    pub(super) fn queue_current_last_price_history(
        &self, now_time_days: f64, scope: &crate::state::TradeStorageScope, _previous: Option<&crate::state::TradeStorageScope>,
    ) {
        // Switching one chart must not append a duplicate point to every other open chart.
        #[cfg(feature = "trade-feed")]
        let added;
        #[cfg(feature = "trade-feed")]
        let scope = match (scope, _previous) {
            (crate::state::TradeStorageScope::Feed(new), Some(crate::state::TradeStorageScope::Feed(old))) => {
                if new.charts.is_subset(&old.charts) { return; }
                added = crate::state::TradeStorageScope::Markets(new.charts.difference(&old.charts).cloned().collect());
                &added
            }
            _ => scope,
        };
        let rows = self.markets.current_last_price_history_rows(scope);
        self.queue_last_price_history(Some(now_time_days), rows);
    }
}

#[cfg(test)]
mod startup_tests {
    use super::*;
    use crate::commands::engine_api::{parse_startup_state, startup_state_fixture};
    use crate::commands::strat::{StratCommand, StratRuntimeState};
    use crate::commands::ui::UICommand;

    #[test]
    fn lost_initial_pushes_are_recovered_once() {
        let mut dispatcher = EventDispatcher::new();
        let data = startup_state_fixture();
        dispatcher.apply_startup_state(parse_startup_state(&data).unwrap());
        assert!(dispatcher.settings.runtime_state.as_ref().unwrap().is_started);
        assert!(dispatcher.settings.kernel_license_state.is_some());
        assert_eq!(dispatcher.settings.profit_state.unwrap().rep_total_profit, 123.5);
        assert_eq!(dispatcher.settings.hyperliquid_requests_left, Some(321));
        assert_eq!(dispatcher.strats.strategies_running(), Some(true));
        assert_eq!(dispatcher.queued_events.len(), 5);
        dispatcher.apply_startup_state(parse_startup_state(&data).unwrap());
        assert_eq!(dispatcher.queued_events.len(), 5, "duplicate recovery must not emit duplicate states");
    }

    #[test]
    fn live_updates_before_and_after_recovery_keep_their_values() {
        let mut dispatcher = EventDispatcher::new();
        let data = startup_state_fixture();
        let mut newer = parse_startup_state(&data).unwrap();
        newer.runtime.is_started = false;
        newer.runtime.prepared_release_version = Some(773);
        newer.license.order_count = 42;
        dispatcher.settings.apply(UICommand::RuntimeState(newer.runtime));
        dispatcher.settings.apply(UICommand::KernelLicenseState(newer.license));
        dispatcher.settings.hyperliquid_requests_left = Some(999);
        dispatcher.strats.apply(StratCommand::RuntimeState(StratRuntimeState { strategies_running: false, active: None }));
        dispatcher.apply_startup_state(parse_startup_state(&data).unwrap());
        assert!(!dispatcher.settings.runtime_state.as_ref().unwrap().is_started);
        assert_eq!(dispatcher.settings.runtime_state.as_ref().unwrap().prepared_release_version, Some(773));
        assert_eq!(dispatcher.settings.kernel_license_state.unwrap().order_count, 42);
        assert_eq!(dispatcher.settings.hyperliquid_requests_left, Some(999));
        assert_eq!(dispatcher.strats.strategies_running(), Some(false));
        assert_eq!(dispatcher.queued_events.len(), 1, "only the missing profit state is recovered");
        let mut profit = dispatcher.settings.profit_state.unwrap();
        profit.rep_total_profit = 500.0;
        dispatcher.settings.apply(UICommand::ProfitState(profit));
        dispatcher.apply_startup_state(parse_startup_state(&data).unwrap());
        assert_eq!(dispatcher.settings.profit_state.unwrap().rep_total_profit, 500.0);
    }
}

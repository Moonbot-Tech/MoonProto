//! Active `MPC_TradesStream` / `MPC_TradesResendResponse` dispatch.
//!
//! This file keeps the Delphi `ProcessTradesStream` machine-effect block
//! together: packet-number recovery, known-market gating, retained-history
//! append, watcher fills, and signal events.

use super::{Event, EventDispatcher, WatcherFillEvent, WatcherFillsEvent};
use crate::commands::trades_stream::{
    decode_trades_packet, parse_watcher_fills, DecodedTradesPacket, TradeSectionRef,
};
use crate::protocol::Command;
use crate::state::history::{utc_shift_from_wire_local, TradesPacketTimeShift, DELPHI_MSECS_PER_DAY};
use crate::state::{
    iter_trades_resend_response, MarketHistoryMMOrderInput, MarketHistoryStreamBatch,
    MarketHistoryStreamSection, MarketHistoryStreamSectionKind, MarketHistoryTradeInput,
    TradesEvent, TradesPacketEffect,
};

#[derive(Clone, Copy)]
struct Route {
    tail: bool,
    history: bool,
    feed: bool,
}

impl Route {
    fn collect(self) -> bool { self.history || self.feed }
}

impl EventDispatcher {
    pub(super) fn client_new_data_trades_stream(
        &mut self,
        payload: &[u8],
        now_ms: i64,
        history_now_time_days: Option<f64>,
        utc_offset_minutes: Option<i64>,
        out: &mut Vec<Event>,
    ) -> bool {
        // Active library: block TradesStream processing until the market indexes are synced.
        if !self.markets.indexes_synchronized {
            return false;
        }
        match decode_trades_packet(payload) {
            Some(decoded) => {
                let effects = self.trades.on_packet_header(decoded.packet_num, decoded.base_time, now_ms);
                self.collect_known_trades_events(
                    &decoded,
                    effects,
                    false,
                    now_ms,
                    history_now_time_days,
                    utc_offset_minutes,
                    out,
                );
                true
            }
            None => {
                Self::push_parse_failed(out, Command::TradesStream, payload);
                false
            }
        }
    }

    pub(super) fn client_new_data_trades_resend_response(
        &mut self,
        payload: &[u8],
        now_ms: i64,
        history_now_time_days: Option<f64>,
        utc_offset_minutes: Option<i64>,
        out: &mut Vec<Event>,
    ) -> bool {
        // Delphi `ProcessTradesResendBatch` feeds every inner packet back into
        // `ProcessTradesStream(..., False)`, so the same fresh-index gate applies.
        if !self.markets.indexes_synchronized {
            return false;
        }
        let mut processed = false;
        for inner in iter_trades_resend_response(payload) {
            match decode_trades_packet(inner) {
                Some(decoded) => {
                    processed = true;
                    let effects = self.trades.on_packet_resend_header(decoded.packet_num, decoded.base_time);
                    self.collect_known_trades_events(
                        &decoded,
                        effects,
                        true,
                        now_ms,
                        history_now_time_days,
                        utc_offset_minutes,
                        out,
                    );
                }
                None => Self::push_parse_failed(out, Command::TradesResendResponse, inner),
            }
        }
        processed
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessTradesStream (TimeShift fix on first row)
    fn ensure_trades_packet_time_shift(
        base_time: f64,
        time_delta_ms: i16,
        now_time_days: Option<f64>,
        packet_time_shift: &mut Option<f64>,
    ) {
        if packet_time_shift.is_none() {
            if let Some(now_time) = now_time_days {
                let event_time = base_time + f64::from(time_delta_ms) / DELPHI_MSECS_PER_DAY;
                *packet_time_shift = Some(utc_shift_from_wire_local(now_time, event_time));
            }
        }
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessTradesStream (Order.Time + TimeShift)
    fn trades_packet_shifted_time(
        base_time: f64,
        time_delta_ms: i16,
        now_time_days: Option<f64>,
        packet_time_shift: &mut Option<f64>,
    ) -> f64 {
        let event_time = base_time + f64::from(time_delta_ms) / DELPHI_MSECS_PER_DAY;
        if packet_time_shift.is_none() {
            if let Some(now_time) = now_time_days {
                *packet_time_shift = Some(utc_shift_from_wire_local(now_time, event_time));
            }
        }
        event_time + packet_time_shift.unwrap_or(0.0)
    }

    // Resolve destinations once per section. Feed-only markets do not update
    // the price tail or take the per-trade market lock.
    #[inline]
    fn trade_route(&self, name: &str, kind: MarketHistoryStreamSectionKind, history: bool) -> Option<Route> {
        use MarketHistoryStreamSectionKind as Kind;
        let scope = self.trade_storage_scope.as_deref();
        let retain = history && (kind != Kind::MMOrders || self.retain_mm_orders);
        #[cfg(feature = "trade-feed")]
        if let Some(crate::state::TradeStorageScope::Feed(plan)) = scope {
            use crate::TradeRowKinds as K;
            let chart = plan.charts.contains(name);
            let stats = kind == Kind::FuturesTrades && plan.analytics(name);
            let feed = plan.records(name, match kind {
                Kind::FuturesTrades => K::TRADES,
                Kind::SpotTrades => K::SPOT,
                Kind::Liquidations => K::LIQUIDATIONS,
                Kind::MMOrders => K::MM_ORDERS,
            });
            let history = retain && (chart || stats);
            return (feed || history).then_some(Route { tail: chart || stats, history, feed });
        }
        self.trade_section_visible_to_active_lib(name).then_some(Route {
            tail: true, history: retain && scope.is_some(), feed: false,
        })
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessTradesStream (per-section apply loop)
    fn apply_known_trades_sections(
        &mut self,
        decoded: &DecodedTradesPacket<'_>,
        _resend: bool,
        now_ms: Option<i64>,
        history_now_time_days: Option<f64>,
        utc_offset_minutes: Option<i64>,
        out: &mut Vec<Event>,
    ) {
        let collect_history =
            history_now_time_days.is_some() && self.market_history.is_some() && now_ms.is_some();
        #[cfg(feature = "trade-feed")]
        let (mut publish, mut store) = (false, false);
        let mut history_sections = Vec::new();
        let mut history_trade_rows = Vec::new();
        let mut history_mm_order_rows = Vec::new();
        let mut add_section = |market: &crate::state::MarketHandle, kind, start, len, route: Route| {
            if len == 0 {
                return;
            }
            #[cfg(feature = "trade-feed")]
            {
                publish |= route.feed;
                store |= route.history;
            }
            #[cfg(not(feature = "trade-feed"))]
            let _ = route;
            history_sections.push(MarketHistoryStreamSection {
                market_name: market.name_arc(),
                kind, start, len,
                #[cfg(feature = "trade-feed")]
                feed: route.feed,
                #[cfg(feature = "trade-feed")]
                store: route.history,
            });
        };
        let mut packet_time_shift = utc_offset_minutes.map(|minutes| -(minutes as f64) / 1440.0);
        for section in decoded.sections() {
            match section {
                TradeSectionRef::Trades(rows) | TradeSectionRef::LiqOrders(rows) => {
                    let Some(market) = self.markets.market_by_index(rows.market_index()) else { continue };
                    let liq = matches!(section, TradeSectionRef::LiqOrders(_));
                    let spot = rows.is_spot();
                    let kind = if liq {
                        MarketHistoryStreamSectionKind::Liquidations
                    } else if spot {
                        MarketHistoryStreamSectionKind::SpotTrades
                    } else {
                        MarketHistoryStreamSectionKind::FuturesTrades
                    };
                    let Some(route) = self.trade_route(market.name(), kind, collect_history) else { continue };
                    let start = history_trade_rows.len();
                    if route.collect() {
                        history_trade_rows.reserve(rows.len());
                    }
                    let tail = now_ms.filter(|_| route.tail && !liq);
                    // A skipped liquidation still sets the pre-Ping packet offset.
                    let count = if liq && !route.collect() { 1 } else { rows.len() };
                    for trade in rows.take(count) {
                        Self::ensure_trades_packet_time_shift(
                            decoded.base_time, trade.time_delta_ms, history_now_time_days, &mut packet_time_shift,
                        );
                        if let Some(time) = tail {
                            self.markets.apply_trade_tail_row(market, spot, trade.price, trade.qty, time);
                        }
                        if route.collect() {
                            history_trade_rows.push(MarketHistoryTradeInput {
                                time_delta_ms: trade.time_delta_ms, price: trade.price, qty: trade.qty,
                            });
                        }
                    }
                    let len = history_trade_rows.len() - start;
                    add_section(market, kind, start, len, route);
                }
                TradeSectionRef::MMOrders(rows) => {
                    let Some(market) = self.markets.market_by_index(rows.market_index()) else { continue };
                    let kind = MarketHistoryStreamSectionKind::MMOrders;
                    let Some(route) = self.trade_route(market.name(), kind, collect_history) else { continue };
                    let start = history_mm_order_rows.len();
                    if route.collect() {
                        history_mm_order_rows.reserve(rows.len());
                    }
                    let count = if route.collect() { rows.len() } else { 1 };
                    for row in rows.take(count) {
                        Self::ensure_trades_packet_time_shift(
                            decoded.base_time, row.time_delta_ms, history_now_time_days, &mut packet_time_shift,
                        );
                        if route.collect() {
                            history_mm_order_rows.push(MarketHistoryMMOrderInput {
                                time_delta_ms: row.time_delta_ms, volume: row.vol, q: row.q, taker: row.taker,
                            });
                        }
                    }
                    add_section(market, kind, start, history_mm_order_rows.len() - start, route);
                }
                TradeSectionRef::WatcherFills {
                    market_index,
                    user,
                    data,
                } => {
                    let Some(market) = self.markets.market_by_index(market_index) else {
                        continue;
                    };
                    let market_name = market.name_arc();
                    if !self.trade_section_visible_to_active_lib(market_name.as_ref()) {
                        continue;
                    }
                    let Some(records) = parse_watcher_fills(data) else {
                        continue;
                    };
                    let mut fills = Vec::with_capacity(records.len());
                    for fill in records {
                        let time = Self::trades_packet_shifted_time(
                            decoded.base_time,
                            fill.time_delta_ms,
                            history_now_time_days,
                            &mut packet_time_shift,
                        );
                        fills.push(WatcherFillEvent {
                            time_ms: (time * DELPHI_MSECS_PER_DAY).round() as i64,
                            time,
                            price: fill.price,
                            qty: fill.qty,
                            z_btc: fill.z_btc,
                            position: fill.position,
                            order_type: fill.order_type,
                            is_short: fill.is_short(),
                            is_open: fill.is_open(),
                            is_taker: fill.is_taker(),
                        });
                    }
                    if !fills.is_empty() {
                        out.push(Event::WatcherFills(WatcherFillsEvent {
                            market_index,
                            market_name,
                            user,
                            fills,
                        }));
                    }
                }
            }
        }
        if history_sections.is_empty() {
            return;
        }
        let Some(now_time) = history_now_time_days else { return };
        let batch = MarketHistoryStreamBatch {
            base_time: decoded.base_time,
            time_shift: TradesPacketTimeShift::from_shift(packet_time_shift),
            now_time,
            sections: history_sections,
            trade_rows: history_trade_rows,
            mm_order_rows: history_mm_order_rows,
        };
        #[cfg(feature = "trade-feed")]
        if publish {
            if let Some(crate::state::TradeStorageScope::Feed(plan)) = self.trade_storage_scope.as_deref() {
                let data = std::sync::Arc::new(batch);
                if store {
                    if let Some(handle) = &self.market_history {
                        handle.send_shared_batch(data.clone());
                    }
                }
                plan.publish(crate::TradeBatch {
                    data, resend: _resend, gap_before: std::mem::take(&mut self.trades.feed_gap),
                });
                return;
            }
        }
        if let Some(handle) = &self.market_history {
            handle.send_stream_batch(batch);
        }
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessTradesStream (gap effects + apply gate)
    fn collect_known_trades_events(
        &mut self,
        decoded: &DecodedTradesPacket<'_>,
        effects: crate::state::TradesPacketEffects,
        resend: bool,
        now_ms: i64,
        history_now_time_days: Option<f64>,
        utc_offset_minutes: Option<i64>,
        out: &mut Vec<Event>,
    ) {
        let mut applied_sections = false;
        for effect in effects.iter() {
            if matches!(&effect, TradesPacketEffect::Apply) && !applied_sections {
                self.apply_known_trades_sections(decoded, resend, Some(now_ms), history_now_time_days, utc_offset_minutes, out);
                applied_sections = true;
            }
            match effect {
                TradesPacketEffect::Apply => out.push(Event::Trade(TradesEvent::Applied {
                    #[cfg(any(test, feature = "diagnostics"))]
                    packet_num: decoded.packet_num,
                    #[cfg(any(test, feature = "diagnostics"))]
                    base_time: decoded.base_time,
                })),
                #[cfg(any(test, feature = "diagnostics"))]
                TradesPacketEffect::GapDetected { start, end } => {
                    out.push(Event::Trade(TradesEvent::GapDetected { start, end }));
                }
                #[cfg(any(test, feature = "diagnostics"))]
                TradesPacketEffect::Duplicate => out.push(Event::Trade(TradesEvent::Duplicate)),
                #[cfg(any(test, feature = "diagnostics"))]
                TradesPacketEffect::OutOfOrder { packet_num } => {
                    out.push(Event::Trade(TradesEvent::OutOfOrder { packet_num }));
                }
                #[cfg(any(test, feature = "diagnostics"))]
                TradesPacketEffect::GapFilled {
                    packet_num,
                    bucket_seq_range,
                } => out.push(Event::Trade(TradesEvent::GapFilled {
                    packet_num,
                    bucket_seq_range,
                })),
                #[cfg(not(any(test, feature = "diagnostics")))]
                _ => {}
            }
        }
    }
}

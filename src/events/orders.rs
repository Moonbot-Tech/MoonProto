//! Active canonical order dispatch for protocol v4.

use super::{ClosedSellOrderReportEvent, Event, EventDispatcher};
use crate::commands::trade::TradeCommand;
use crate::protocol::Command;

impl EventDispatcher {
    pub(super) fn client_new_data_order(
        &mut self,
        payload: &[u8],
        now_ms: i64,
        out: &mut Vec<Event>,
    ) {
        match TradeCommand::parse_for_apply(payload) {
            Some(TradeCommand::ReportChartPage(page)) => {
                self.report_charts.on_page(page, std::time::Instant::now());
            }
            Some(TradeCommand::StopLossResult { action_id, order_id, previous }) => {
                self.orders.complete_stop_loss(action_id, order_id, previous);
            }
            Some(TradeCommand::OrderLinesPage(page)) => {
                self.order_line_requests.on_page(page, std::time::Instant::now(), out);
            }
            Some(TradeCommand::ClosedSellOrderReport(report)) => {
                out.push(Event::ClosedSellOrderReport(ClosedSellOrderReportEvent {
                    db_id: report.db_id,
                    sql: report.sql,
                }));
            }
            Some(TradeCommand::ReportRowUpsert(report)) => {
                let mut events = Vec::new();
                if self.reports.apply_live_upsert(
                    report.rec_id,
                    &report.row,
                    &mut events,
                    &mut self.report_controls,
                ) {
                    out.extend(events.into_iter().map(Event::Report));
                } else {
                    Self::push_parse_failed(out, Command::Order, payload);
                }
            }
            Some(TradeCommand::ReportRowDelete(report)) => {
                let mut events = Vec::new();
                if self.reports.apply_live_delete(
                    report.rec_id,
                    &mut events,
                    &mut self.report_controls,
                ) {
                    out.extend(events.into_iter().map(Event::Report));
                } else {
                    Self::push_parse_failed(out, Command::Order, payload);
                }
            }
            Some(TradeCommand::ReportSetRowsDeleted(report)) => {
                let change = crate::state::ReportRowsDeleted::new(
                    report.deleted,
                    report.ranges.into_iter().map(|(from_rec_id, to_rec_id)| {
                        crate::state::ReportRecIdRange::new(from_rec_id, to_rec_id)
                    }),
                    report.singles,
                );
                let mut events = Vec::new();
                self.reports.apply_rows_deleted(change, &mut events);
                out.extend(events.into_iter().map(Event::Report));
            }
            Some(TradeCommand::ReportAliveMap(report)) => {
                let mut events = Vec::new();
                if self
                    .reports
                    .apply_alive_map(report, &mut events, &mut self.report_controls)
                {
                    out.extend(events.into_iter().map(Event::Report));
                } else {
                    Self::push_parse_failed(out, Command::Order, payload);
                }
            }
            Some(TradeCommand::ReportTrace(report)) => {
                let mut events = Vec::new();
                self.reports.traces.complete(report.request_uid, Ok(&report.blob), &mut events);
                out.extend(events.into_iter().map(Event::Report));
            }
            Some(TradeCommand::ReportSyncPage(report)) => {
                let mut events = Vec::new();
                if self
                    .reports
                    .apply_sync_page(report, &mut events, &mut self.report_controls)
                {
                    out.extend(events.into_iter().map(Event::Report));
                } else {
                    Self::push_parse_failed(out, Command::Order, payload);
                }
            }
            Some(TradeCommand::ReportSchema(report)) => {
                let mut events = Vec::new();
                if self
                    .reports
                    .apply_schema(report, &mut events, &mut self.report_controls)
                {
                    out.extend(events.into_iter().map(Event::Report));
                } else {
                    Self::push_parse_failed(out, Command::Order, payload);
                }
            }
            Some(command) => self.process_command_order(command, now_ms, out),
            None => Self::push_parse_failed(out, Command::Order, payload),
        }
    }

    pub(super) fn process_command_order(
        &mut self,
        command: TradeCommand,
        now_ms: i64,
        out: &mut Vec<Event>,
    ) {
        let server_time_delta = self.current_server_time_delta();
        let markets = &self.markets;
        let market_exists = |name: &str| markets.get(name).is_some();
        self.orders.apply_protocol(
            command,
            now_ms,
            self.last_known_server_token,
            self.last_known_peer_app_token,
            server_time_delta,
            &market_exists,
            &mut |event| out.push(Event::Order(event)),
            &mut self.order_repairs,
        );
    }

    pub(super) fn rescan_parked_orders(&mut self, now_ms: i64, out: &mut Vec<Event>) {
        let markets = &self.markets;
        let market_exists = |name: &str| markets.get(name).is_some();
        self.orders
            .rescan_parked(now_ms, &market_exists, &mut |event| out.push(Event::Order(event)));
    }

    pub(crate) fn tick_orders_into(&mut self, now_ms: i64, out: &mut Vec<Event>) {
        for event in self.orders.tick_bulk_replace_timeouts(now_ms) {
            out.push(Event::Order(event));
        }
        for event in self.orders.tick_order_trace_line_shrink(now_ms) {
            out.push(Event::Order(event));
        }
        self.drain_deferred_order_removals_due(now_ms, out);
    }

    pub(crate) fn tick_orders_active_actions(
        &mut self,
        now_ms: i64,
        out: &mut Vec<Event>,
        _actions: &mut Vec<super::ActiveAction>,
    ) {
        if self.orders.has_due_tick_work(now_ms) {
            self.tick_orders_into(now_ms, out);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{
        ReportAliveMapOutcome, ReportAliveMapRequest, ReportAliveMapTicket, ReportEvent,
        ReportRecIdRange, ReportRowsDeleted,
    };

    #[test]
    fn report_trace_packet_becomes_a_typed_event_without_touching_live_orders() {
        let mut dispatcher = EventDispatcher::new();
        let ticket = crate::ReportTraceTicket { request_id: 77, report_uid: -88 };
        dispatcher.reports.traces.begin(ticket, std::time::Instant::now());
        let mut blob = vec![1, 1, 1]; // Version, own, buy.
        blob.extend_from_slice(&12.345678901234_f64.to_le_bytes());
        blob.extend_from_slice(&1_800_000_000_123_i64.to_le_bytes());
        blob.extend_from_slice(&1u32.to_le_bytes());
        blob.extend_from_slice(&1_799_999_999_999_i64.to_le_bytes());
        blob.extend_from_slice(&0.000012345678901234_f64.to_le_bytes());
        let mut payload = vec![crate::commands::report::CMD_TRACE];
        payload.extend_from_slice(&crate::commands::registry::CURRENT_PROTO_CMD_VER.to_le_bytes());
        payload.extend_from_slice(&999u64.to_le_bytes());
        payload.extend_from_slice(&ticket.request_id.to_le_bytes());
        payload.extend_from_slice(&(blob.len() as u32).to_le_bytes());
        payload.extend_from_slice(&blob);
        let mut out = Vec::new();
        dispatcher.client_new_data_order(&payload, 0, &mut out);
        let [Event::Report(ReportEvent::TraceReady { ticket: actual, traces })] = out.as_slice() else {
            panic!("unexpected events: {out:?}");
        };
        assert_eq!(*actual, ticket);
        assert_eq!(traces.len(), 1);
        assert!(traces[0].own);
        assert_eq!(traces[0].order_type, crate::commands::trade::OrderType::Buy);
        assert_eq!(traces[0].points[0].time.unix_millis(), 1_799_999_999_999);
        assert_eq!(traces[0].points[0].price, 0.000012345678901234);
    }

    #[test]
    fn set_rows_deleted_packet_becomes_a_typed_report_event() {
        let expected = ReportRowsDeleted::new(
            true,
            [ReportRecIdRange::new(10, 20), ReportRecIdRange::new(90, 80)],
            [30, 40],
        );
        let payload = crate::commands::report::build_set_rows_deleted(77, &expected);
        let mut dispatcher = EventDispatcher::new();
        let mut out = Vec::new();

        dispatcher.client_new_data_order(&payload, 0, &mut out);

        match out.as_slice() {
            [Event::Report(ReportEvent::RowsDeleted(actual))] => {
                assert_eq!(actual, &expected);
            }
            other => panic!("unexpected events: {other:?}"),
        }
    }

    #[test]
    fn alive_map_packet_completes_the_matching_operation() {
        let mut dispatcher = EventDispatcher::new();
        let request_uid = dispatcher.begin_report_alive_map(
            ReportAliveMapTicket { sync_id: 78 },
            ReportAliveMapRequest {
                epoch: 91,
                up_to_rec_id: 9,
            },
        );
        let mut data = vec![2, 0];
        data.extend_from_slice(&crate::compression::synlz_compress(&[0x01, 0x00]));
        let mut payload = vec![crate::commands::report::CMD_ALIVE_MAP];
        payload.extend_from_slice(&crate::commands::registry::CURRENT_PROTO_CMD_VER.to_le_bytes());
        payload.extend_from_slice(&79u64.to_le_bytes());
        payload.extend_from_slice(&request_uid.to_le_bytes());
        payload.extend_from_slice(&91i32.to_le_bytes());
        payload.extend_from_slice(&9i64.to_le_bytes());
        payload.extend_from_slice(&(data.len() as u32).to_le_bytes());
        payload.extend_from_slice(&data);
        let mut out = Vec::new();

        dispatcher.client_new_data_order(&payload, 0, &mut out);

        match out.as_slice() {
            [Event::Report(ReportEvent::AliveMapComplete(done))] => {
                assert_eq!(done.ticket.sync_id, 78);
                assert_eq!(done.epoch, 91);
                assert_eq!(done.outcome, ReportAliveMapOutcome::Snapshot);
                assert_eq!(done.is_alive(1), Some(true));
                assert_eq!(done.is_alive(9), Some(false));
            }
            other => panic!("unexpected events: {other:?}"),
        }
    }
}

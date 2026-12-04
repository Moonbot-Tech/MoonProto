//! Requested sections of a saved trade chart, separate from live market history.

use crate::{MoonTime, OrderLinePoint, OrderType};
use super::{MiniCandle, TradeHistoryRow};
use std::collections::HashMap;
use std::sync::mpsc;
use std::time::{Duration, Instant};
use crate::commands::chunked_response::{ChunkedResponseAggregator, ChunkedResponseResult};

const TIMEOUT: Duration = Duration::from_millis(crate::api_pending::DEFAULT_PENDING_TIMEOUT_MS as u64);

/// Independently selectable chart sections. Combine constants with `|`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReportChartSections(pub(crate) u32);

impl ReportChartSections {
    pub const TRADES: Self = Self(1);
    pub const ORDER_LINES: Self = Self(2);
    pub const MINI_CANDLES: Self = Self(4);
    pub const PRICES: Self = Self(8);
    pub const ALL: Self = Self(15);
}

impl std::ops::BitOr for ReportChartSections {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self { Self(self.0 | rhs.0) }
}

/// Original saved data. `None` means a section was omitted; `Some(empty)` is a successful empty section.
#[derive(Debug, Clone, PartialEq)]
pub struct ReportChart {
    pub report_uid: i64,
    pub trades: Option<Vec<TradeHistoryRow>>,
    pub order_lines: Option<ReportChartOrderLines>,
    /// Chronological rows; trade count and min/max prices are not OHLC candles.
    pub mini_candles: Option<Vec<MiniCandle>>,
    pub prices: Option<ReportChartPrices>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReportChartOrderLines {
    pub segments: Vec<ReportChartOrder>,
    pub figures: Vec<ReportChartFigure>,
}

/// A main horizontal segment. It may have no associated move figure.
#[derive(Debug, Clone, PartialEq)]
pub struct ReportChartOrder {
    /// Join with figures by this ID AND order type within this snapshot. `None` cannot be joined.
    pub native_order_id: Option<i64>,
    pub order_type: OrderType,
    pub is_closed: bool,
    pub canceled: bool,
    pub is_short: bool,
    pub own_leg: bool,
    pub emulator: Option<bool>,
    pub create_time: MoonTime,
    pub close_time: Option<MoonTime>,
    pub mean_price: f64,
}

/// Original confirmed geometry; figures can exist without a main segment.
#[derive(Debug, Clone, PartialEq)]
pub struct ReportChartFigure {
    pub native_order_id: Option<i64>,
    pub order_type: OrderType,
    pub stop_price: f64,
    pub stop_time: MoonTime,
    /// Preserves the saved drawing order, including repeated timestamps.
    pub points: Vec<OrderLinePoint>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReportChartPrice {
    pub time: MoonTime,
    pub price: f32,
}

/// Three independent chronological series. No interpolation or synthesized values.
#[derive(Debug, Clone, PartialEq)]
pub struct ReportChartPrices {
    pub last_price: Vec<ReportChartPrice>,
    pub last_avg_price: Vec<ReportChartPrice>,
    pub mark_price: Vec<ReportChartPrice>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReportChartError {
    /// The core has no accessible saved file now. A later explicit request may succeed.
    FileUnavailable,
    TimedOut,
    /// The connection changed, the runtime stopped, or the request could not be sent.
    Interrupted,
    InvalidResponse,
    Core(String),
}

impl std::fmt::Display for ReportChartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::FileUnavailable => "saved report chart is currently unavailable",
            Self::TimedOut => "report chart request timed out",
            Self::Interrupted => "report chart request was interrupted",
            Self::InvalidResponse => "invalid report chart response",
            Self::Core(error) => error,
        })
    }
}

impl std::error::Error for ReportChartError {}

/// One independent request, even when another ticket requests the same report row.
#[derive(Debug)]
pub struct ReportChartTicket {
    pub request_id: u64,
    pub report_uid: i64,
    pub sections: ReportChartSections,
    pub(crate) reply: mpsc::Receiver<Result<ReportChart, ReportChartError>>,
}

impl ReportChartTicket {
    /// Consume the result once. `Ok(None)` means the download is still in progress.
    pub fn try_result(&self) -> Result<Option<ReportChart>, ReportChartError> {
        match self.reply.try_recv() {
            Ok(result) => result.map(Some),
            Err(mpsc::TryRecvError::Empty) => Ok(None),
            Err(mpsc::TryRecvError::Disconnected) => Err(ReportChartError::Interrupted),
        }
    }
}

pub(crate) type ChartReply = mpsc::Sender<Result<ReportChart, ReportChartError>>;

struct PendingChart {
    report_uid: i64,
    reply: ChartReply,
    deadline: Instant,
    chunks: ChunkedResponseAggregator,
}

#[derive(Default)]
pub(crate) struct ReportChartRequests {
    pending: HashMap<u64, PendingChart>,
}

impl ReportChartRequests {
    pub(crate) fn begin(&mut self, uid: u64, report_uid: i64, reply: ChartReply, now: Instant) {
        self.pending.insert(uid, PendingChart {
            report_uid, reply, deadline: now + TIMEOUT, chunks: ChunkedResponseAggregator::new("ReportChart"),
        });
    }

    pub(crate) fn fail(&mut self, uid: u64, error: ReportChartError) {
        if let Some(pending) = self.pending.remove(&uid) { let _ = pending.reply.send(Err(error)); }
    }

    pub(crate) fn interrupt(&mut self) {
        self.pending.clear(); // Dropping the senders completes their tickets as Interrupted.
    }

    pub(crate) fn on_progress(&mut self, uid: u64, at: Instant) {
        if let Some(pending) = self.pending.get_mut(&uid) { pending.deadline = pending.deadline.max(at + TIMEOUT); }
    }

    pub(crate) fn tick(&mut self, now: Instant) {
        self.pending.retain(|_, pending| {
            if now < pending.deadline { return true; }
            let _ = pending.reply.send(Err(ReportChartError::TimedOut));
            false
        });
    }

    pub(crate) fn on_page(&mut self, page: crate::commands::order_lines::OrderLinesPage, now: Instant) {
        let uid = page.header.uid;
        let Some(pending) = self.pending.get_mut(&uid) else { return };
        if page.data[2..4] == [0, 0] {
            let error = String::from_utf8(page.data[4..].to_vec())
                .map(ReportChartError::Core).unwrap_or(ReportChartError::InvalidResponse);
            self.fail(uid, error);
            return;
        }
        match pending.chunks.on_chunk(page.data.into()) {
            ChunkedResponseResult::Ignored => {},
            ChunkedResponseResult::Stored => pending.deadline = now + TIMEOUT,
            ChunkedResponseResult::Complete(payload) => {
                let pending = self.pending.remove(&uid).unwrap();
                let result = parse_chart(payload.reader(), payload.len(), pending.report_uid);
                let _ = pending.reply.send(result);
            }
        }
    }
}

mod wire;
use wire::parse_chart;

#[cfg(test)]
mod tests;

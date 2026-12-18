//! Optional, bounded live recording independent of detailed chart storage.
use std::collections::{BTreeSet, VecDeque};
use std::num::NonZeroUsize;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::state::history_worker::{MarketHistoryStreamBatch, MarketHistoryStreamSection, MarketHistoryStreamSectionKind as Kind};
use crate::state::{MMOrderCompanionData, TradeHistoryRow};
use crate::MoonTime;

/// Sections to record. Combine kinds with bitwise OR.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TradeRowKinds(u8);

impl TradeRowKinds {
    /// Main tape of the connected exchange, including a spot-only core.
    pub const TRADES: Self = Self(1);
    /// Additional spot tape on a futures core.
    pub const SPOT: Self = Self(2);
    /// Liquidation rows.
    pub const LIQUIDATIONS: Self = Self(4);
    /// Heat map rows, including taker addresses when provided.
    pub const MM_ORDERS: Self = Self(8);

    pub(crate) fn includes(self, kind: Self) -> bool {
        self.0 & kind.0 != 0
    }
}

impl std::ops::BitOr for TradeRowKinds {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self { Self(self.0 | rhs.0) }
}

/// Recording preferences. The application sets the maximum unread packet count.
#[derive(Debug)]
pub struct TradeFeedConfig {
    pub(crate) kinds: TradeRowKinds,
    capacity: NonZeroUsize,
    markets: Option<BTreeSet<String>>,
    analytics: bool,
}

impl TradeFeedConfig {
    /// Record these kinds on all markets, with no chart or screener storage.
    pub fn new(kinds: TradeRowKinds, capacity: NonZeroUsize) -> Self {
        Self { kinds, capacity, markets: None, analytics: false }
    }

    /// Restrict recording and background analytics to the listed markets.
    pub fn for_markets(mut self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.markets = Some(names.into_iter().map(Into::into).collect());
        self
    }

    /// Keep the screener's rolling statistics and sealed five-minute candles.
    pub fn with_analytics(mut self) -> Self {
        self.analytics = true;
        self
    }

    fn contains(&self, name: &str) -> bool {
        self.markets.as_ref().is_none_or(|names| names.contains(name))
    }
}

/// Live batches in application order. Drain on the existing trade wakeup.
/// Replacing the trade subscription stops this reader from receiving new packets.
pub struct TradeFeed(Arc<Output>);

impl TradeFeed {
    /// Receive one packet without waiting for the network or the history writer.
    pub fn try_recv(&self) -> Option<TradeBatch> {
        self.0.queue.lock().pop_front()
    }
}

#[derive(Debug)]
struct Output {
    config: TradeFeedConfig,
    queue: Mutex<VecDeque<TradeBatch>>,
}

#[derive(Clone, Debug)]
pub(crate) struct FeedScope {
    output: Arc<Output>,
    pub(crate) charts: BTreeSet<String>,
}

impl PartialEq for FeedScope {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.output, &other.output) && self.charts == other.charts
    }
}
impl Eq for FeedScope {}

impl FeedScope {
    pub(crate) fn new(config: TradeFeedConfig) -> (Self, TradeFeed) {
        let output = Arc::new(Output { config, queue: Mutex::default() });
        (Self { output: output.clone(), charts: BTreeSet::new() }, TradeFeed(output))
    }

    pub(crate) fn wants_mm(&self) -> bool {
        self.output.config.kinds.includes(TradeRowKinds::MM_ORDERS)
    }

    pub(crate) fn records(&self, market: &str, kind: TradeRowKinds) -> bool {
        self.output.config.kinds.includes(kind) && self.output.config.contains(market)
    }

    pub(crate) fn analytics(&self, market: &str) -> bool {
        self.output.config.analytics && self.output.config.contains(market)
    }

    pub(crate) fn needs_candles(&self) -> bool {
        !self.charts.is_empty() || (self.output.config.analytics
            && self.output.config.markets.as_ref().is_none_or(|names| !names.is_empty()))
    }

    pub(crate) fn same_candle_scope(&self, next: &Self) -> bool {
        Arc::ptr_eq(&self.output, &next.output)
            && self.charts.symmetric_difference(&next.charts).all(|n| self.analytics(n))
    }

    pub(crate) fn publish(&self, mut batch: TradeBatch) {
        let mut queue = self.output.queue.lock();
        if queue.len() == self.output.config.capacity.get() {
            queue.pop_front();
            queue.front_mut().unwrap_or(&mut batch).gap_before = true;
        }
        queue.push_back(batch);
    }
}

/// One applied live packet. Chart downloads never enter this stream.
#[derive(Debug)]
pub struct TradeBatch {
    pub(crate) data: Arc<MarketHistoryStreamBatch>,
    /// The packet came from the core's resend cache.
    pub resend: bool,
    /// Continuity was lost before this batch (session, recovery or local overrun).
    /// This signal is stream-wide, since the missing markets may be unknown.
    pub gap_before: bool,
}

impl TradeBatch {
    /// Matching non-empty sections in their original delivery order.
    pub fn sections(&self) -> impl Iterator<Item = TradeSection<'_>> {
        self.data.sections.iter().filter(|s| s.feed).map(|section| TradeSection { batch: &self.data, section })
    }
}

/// A named, homogeneous section of a live packet.
pub struct TradeSection<'a> {
    batch: &'a MarketHistoryStreamBatch,
    section: &'a MarketHistoryStreamSection,
}

impl TradeSection<'_> {
    /// Name resolved against the catalog at receive time.
    pub fn market(&self) -> &str { &self.section.market_name }

    /// Exactly one of the requested kinds.
    pub fn kind(&self) -> TradeRowKinds {
        match self.section.kind {
            Kind::FuturesTrades => TradeRowKinds::TRADES,
            Kind::SpotTrades => TradeRowKinds::SPOT,
            Kind::Liquidations => TradeRowKinds::LIQUIDATIONS,
            Kind::MMOrders => TradeRowKinds::MM_ORDERS,
        }
    }

    /// Read directly from the shared packet using its original clock correction.
    pub fn rows(&self) -> impl ExactSizeIterator<Item = TradeRow> + '_ {
        let b = self.batch;
        let mut shift = b.time_shift;
        let mm = self.section.kind == Kind::MMOrders;
        (self.section.start..self.section.start + self.section.len).map(move |i| {
            if mm {
                let r = b.mm_order_rows[i];
                TradeRow::MarketMaker {
                    time: shift.shifted_time(b.base_time, r.time_delta_ms, b.now_time),
                    volume: r.volume, q: r.q,
                    companion: r.taker.map(|taker| MMOrderCompanionData {
                        taker, color: crate::state::hl_address_color(taker),
                    }),
                }
            } else {
                let r = b.trade_rows[i];
                TradeRow::Trade(TradeHistoryRow {
                    time: shift.shifted_time(b.base_time, r.time_delta_ms, b.now_time),
                    price: r.price, qty: r.qty,
                })
            }
        })
    }
}

/// A trade, liquidation or heat map entry. The section identifies the source.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TradeRow {
    Trade(TradeHistoryRow),
    MarketMaker { time: MoonTime, volume: f32, q: f32, companion: Option<MMOrderCompanionData> },
}

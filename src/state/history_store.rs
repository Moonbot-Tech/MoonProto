//! Active-library retained history store.
//!
//! `MarketHistoryStore` is the per-market single-writer side owned by
//! `MarketHistoryWorker`. Public code receives cloneable [`SeqRingReader`]
//! handles; the dense retained rings use short read/write locks, but the UDP
//! protocol receive path is not the history writer.

use std::cmp::Ordering;
use std::sync::Arc;

use crate::state::eps::EpsProfile;
use crate::state::history::{
    compact_trades_to_mini_candles, hl_address_color, Candle5mRow, DerivedDeltaSnapshot,
    LastPricePoint, MMOrderCompanionData, MMOrderHistoryRow, MarkPricePoint, MarketDerivedSnapshot,
    MiniCandle, RollingPriceRanges, RollingTradeVolumeSnapshot, RollingTradeVolumes,
    TradeHistoryRow, TradesPacketTimeShift, MINI_CANDLE_SPLIT_MS,
};
use crate::state::seq_ring::{SeqRingReader, SeqRingWriter};
#[cfg(any(test, feature = "diagnostics"))]
use crate::state::seq_ring::{SeqRingRow, SeqRingTimedRow};
use crate::MoonTime;
use parking_lot::RwLock;

const FIVE_MINUTES_MS: i64 = 5 * 60 * 1_000;
const STALE_CANDLES_SNAPSHOT_MS: i64 = 11 * 60 * 1_000;
// On-demand archive: 200ms aggregation and roughly 250ms history drain, no chart cache.
const ARCHIVE_LIVE_TAIL_MS: i64 = 1_000;

mod config;
mod derived;
mod registry;

pub(crate) use self::config::TradeStorageScope;
#[cfg(test)]
use self::config::GB;
pub use self::config::{MarketHistoryConfig, MarketHistorySizing};
#[cfg(test)]
use self::derived::combine_deltas;
pub(crate) use self::registry::MarketHistoryRegistry;

type SharedMarketName = Arc<str>;
pub(crate) type FullMarkets = Option<Arc<std::collections::HashSet<String>>>;

#[derive(Clone, Default)]
pub struct MarketHistoryReaders {
    pub futures_trades: Option<SeqRingReader<TradeHistoryRow>>,
    pub spot_trades: Option<SeqRingReader<TradeHistoryRow>>,
    pub liquidations: Option<SeqRingReader<TradeHistoryRow>>,
    pub mm_orders: Option<SeqRingReader<MMOrderHistoryRow>>,
    pub mm_order_companion: Option<SeqRingReader<MMOrderCompanionData>>,
    pub last_prices: Option<SeqRingReader<LastPricePoint>>,
    pub mark_prices: Option<SeqRingReader<MarkPricePoint>>,
    pub mini_candles: Option<SeqRingReader<MiniCandle>>,
    pub candles_5m: Option<SeqRingReader<Candle5mRow>>,
}

impl MarketHistoryReaders {
    /// Has reduced depth actually displaced data that a chart archive can restore?
    /// Check on renewed demand, after selecting this market for full history.
    pub fn archive_trimmed(&self) -> bool {
        self.trades_trimmed() || self.prices_trimmed()
            || self.mini_candles.as_ref().is_some_and(SeqRingReader::trimmed)
            || self.liquidations.as_ref().is_some_and(SeqRingReader::trimmed)
    }

    fn trades_trimmed(&self) -> bool {
        self.futures_trades.as_ref().is_some_and(SeqRingReader::trimmed)
    }

    fn prices_trimmed(&self) -> bool {
        self.last_prices.as_ref().is_some_and(SeqRingReader::trimmed)
    }
}

#[derive(Clone, Default)]
pub(crate) struct MarketHistoryReadHandle {
    inner: Arc<RwLock<MarketHistoryReadState>>,
}

#[derive(Clone, Default)]
struct MarketHistoryReadState {
    readers: MarketHistoryReaders,
    rolling_volumes: RollingTradeVolumes,
    derived: MarketDerivedSnapshot,
}

impl MarketHistoryReadHandle {
    pub(crate) fn readers(&self) -> MarketHistoryReaders {
        self.inner.read().readers.clone()
    }

    pub(crate) fn rolling_volumes(&self, now_time: MoonTime) -> RollingTradeVolumeSnapshot {
        self.inner.read().rolling_volumes.snapshot(now_time)
    }

    pub(crate) fn derived_snapshot(&self) -> MarketDerivedSnapshot {
        self.inner.read().derived
    }

    fn publish(&self, rolling_volumes: &RollingTradeVolumes, derived: MarketDerivedSnapshot) {
        let mut state = self.inner.write();
        state.rolling_volumes = rolling_volumes.clone();
        state.derived = derived;
    }

    fn publish_derived(&self, derived: MarketDerivedSnapshot) {
        self.inner.write().derived = derived;
    }
}

pub(crate) struct MarketHistoryStore {
    #[cfg(feature = "trade-feed")]
    chart: bool,
    #[cfg(feature = "trade-feed")]
    live_analytics: bool,
    futures_trades: Option<SeqRingWriter<TradeHistoryRow>>,
    spot_trades: Option<SeqRingWriter<TradeHistoryRow>>,
    liquidations: Option<SeqRingWriter<TradeHistoryRow>>,
    mm_orders: Option<SeqRingWriter<MMOrderHistoryRow>>,
    mm_order_companion: Option<SeqRingWriter<MMOrderCompanionData>>,
    last_prices: Option<SeqRingWriter<LastPricePoint>>,
    mark_prices: Option<SeqRingWriter<MarkPricePoint>>,
    mini_candles: Option<SeqRingWriter<MiniCandle>>,
    candles_5m: Option<SeqRingWriter<Candle5mRow>>,
    readers: MarketHistoryReaders,
    read_handle: MarketHistoryReadHandle,
    evicted_futures_for_compaction: Vec<TradeHistoryRow>,
    futures_archive_end: Option<MoonTime>,
    heatmap_end: MoonTime,
    mini_scratch: Vec<MiniCandle>,
    rolling_volumes: RollingTradeVolumes,
    rolling_volumes_publish_dirty: bool,
    rolling_last_price_ranges: RollingPriceRanges,
    /// In-progress 5m candle: a separate accumulator, NOT stored in the
    /// `candles_5m` ring (which holds only sealed, end-stamped candles).
    current_candle: Option<Candle5mRow>,
    trade_analytics_dirty: bool,
    last_price_analytics_dirty: bool,
    last_price_received_since_refresh: bool,
    last_price_analytics_bucket: Option<i64>,
    short_analytics_bucket: Option<i64>,
    sealed_candle_analytics_dirty: bool,
    current_candle_analytics_dirty: bool,
    sealed_candle_analytics_bucket: Option<i64>,
    sealed_candle_derived: Option<derived::CandleDerivedAccumulator>,
    derived: MarketDerivedSnapshot,
    eps_profile: EpsProfile,
    deltas_by_trades: bool,
    #[cfg(test)]
    last_refresh_work: derived::DerivedRefreshWork,
}

impl MarketHistoryStore {
    #[cfg(test)]
    pub(crate) fn new(config: MarketHistoryConfig) -> Self {
        Self::new_with_eps_profile(config, EpsProfile::default(), true)
    }

    pub(crate) fn new_with_eps_profile(
        config: MarketHistoryConfig,
        eps_profile: EpsProfile,
        chart: bool,
    ) -> Self {
        let (candles_5m, candles_reader) = optional_ring::<Candle5mRow>(config.candles_5m_capacity);

        let mut store = Self {
            #[cfg(feature = "trade-feed")]
            chart,
            #[cfg(feature = "trade-feed")]
            live_analytics: false,
            futures_trades: None,
            spot_trades: None,
            liquidations: None,
            mm_orders: None,
            mm_order_companion: None,
            last_prices: None,
            mark_prices: None,
            mini_candles: None,
            candles_5m,
            readers: MarketHistoryReaders { candles_5m: candles_reader, ..Default::default() },
            read_handle: MarketHistoryReadHandle::default(),
            evicted_futures_for_compaction: Vec::new(),
            futures_archive_end: None,
            heatmap_end: MoonTime::MIN,
            mini_scratch: Vec::new(),
            rolling_volumes: RollingTradeVolumes::default(),
            rolling_volumes_publish_dirty: false,
            rolling_last_price_ranges: RollingPriceRanges::default(),
            current_candle: None,
            trade_analytics_dirty: false,
            last_price_analytics_dirty: false,
            last_price_received_since_refresh: false,
            last_price_analytics_bucket: None,
            short_analytics_bucket: None,
            sealed_candle_analytics_dirty: false,
            current_candle_analytics_dirty: false,
            sealed_candle_analytics_bucket: None,
            sealed_candle_derived: None,
            derived: MarketDerivedSnapshot::default(),
            eps_profile,
            deltas_by_trades: false,
            #[cfg(test)]
            last_refresh_work: derived::DerivedRefreshWork::default(),
        };
        store.configure_chart(config, chart);
        store
    }

    // The history worker owns all writers. Old readers keep their original
    // allocation. Sealed candles and rolling statistics survive chart changes.
    fn configure_chart(&mut self, cfg: MarketHistoryConfig, chart: bool) {
        #[cfg(feature = "trade-feed")]
        { self.chart = chart; }
        let depth = |n| if chart { n } else { 0 };
        let r = &mut self.readers;
        (self.futures_trades, r.futures_trades) = optional_ring(depth(cfg.futures_trades_capacity));
        (self.spot_trades, r.spot_trades) = optional_ring(depth(cfg.spot_trades_capacity));
        (self.liquidations, r.liquidations) = optional_ring(depth(cfg.liquidation_capacity));
        (self.mm_orders, r.mm_orders) = optional_ring(depth(cfg.mm_orders_capacity));
        (self.mm_order_companion, r.mm_order_companion) = optional_ring(depth(cfg.mm_orders_capacity));
        (self.last_prices, r.last_prices) = optional_ring(depth(cfg.last_price_capacity));
        (self.mark_prices, r.mark_prices) = optional_ring(depth(cfg.last_price_capacity));
        (self.mini_candles, r.mini_candles) = optional_ring(depth(cfg.mini_candles_capacity));
        self.evicted_futures_for_compaction = Vec::new();
        self.mini_scratch = Vec::new();
        self.futures_archive_end = None;
        self.heatmap_end = MoonTime::MIN;
        self.read_handle.inner.write().readers = r.clone();
    }

    fn set_short(&mut self, cfg: MarketHistoryConfig, short: bool) {
        let trades = if short { 2_000 } else { usize::MAX };
        let points = if short { 500 } else { usize::MAX };
        if let Some(writer) = &mut self.futures_trades {
            let compact = self.mini_candles.as_ref().map(|_| &mut self.evicted_futures_for_compaction);
            writer.resize_trades(cfg.futures_trades_capacity, trades, compact);
        }
        if let Some(writer) = &mut self.spot_trades {
            writer.resize_trades(cfg.spot_trades_capacity, trades, None);
        }
        if let Some(writer) = &mut self.last_prices {
            writer.resize(cfg.last_price_capacity, points);
        }
        if let Some(writer) = &mut self.mark_prices {
            writer.resize(cfg.last_price_capacity, points);
        }
        if let Some(writer) = &mut self.liquidations {
            writer.resize(cfg.liquidation_capacity, points);
        }
        if let Some(writer) = &mut self.mini_candles {
            writer.resize(cfg.mini_candles_capacity, points);
        }
        if short && !self.evicted_futures_for_compaction.is_empty() {
            // Fold the displaced rows now. Do not retain a full tape in scratch space.
            self.compact_evicted_futures(MoonTime::MAX);
            self.evicted_futures_for_compaction = Vec::new();
            self.mini_scratch = Vec::new();
        }
    }

    pub(crate) fn set_eps_profile(&mut self, eps_profile: EpsProfile) {
        if self.eps_profile == eps_profile {
            return;
        }
        self.eps_profile = eps_profile;
        self.last_price_analytics_dirty = true;
        self.sealed_candle_analytics_dirty = true;
        self.current_candle_analytics_dirty = true;
    }

    pub(crate) fn set_deltas_by_trades(&mut self, enabled: bool) {
        if self.deltas_by_trades == enabled {
            return;
        }
        self.deltas_by_trades = enabled;
        self.trade_analytics_dirty = true;
        self.derived.trade_deltas = DerivedDeltaSnapshot::default();
    }

    pub(crate) fn warm_up_memory(&mut self, page_size: usize) -> usize {
        warm_optional_ring(&mut self.futures_trades, page_size)
            + warm_optional_ring(&mut self.spot_trades, page_size)
            + warm_optional_ring(&mut self.liquidations, page_size)
            + warm_optional_ring(&mut self.mm_orders, page_size)
            + warm_optional_ring(&mut self.mm_order_companion, page_size)
            + warm_optional_ring(&mut self.last_prices, page_size)
            + warm_optional_ring(&mut self.mark_prices, page_size)
            + warm_optional_ring(&mut self.mini_candles, page_size)
            + warm_optional_ring(&mut self.candles_5m, page_size)
    }

    #[cfg(test)]
    pub(crate) fn readers(&self) -> MarketHistoryReaders {
        self.readers.clone()
    }

    pub(crate) fn read_handle(&self) -> MarketHistoryReadHandle {
        self.read_handle.clone()
    }

    #[cfg(test)]
    pub(crate) fn rolling_volumes_snapshot(
        &self,
        now_time: MoonTime,
    ) -> RollingTradeVolumeSnapshot {
        self.rolling_volumes.snapshot(now_time)
    }

    #[cfg(test)]
    pub(crate) fn derived_snapshot(&self) -> MarketDerivedSnapshot {
        self.derived
    }

    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) fn diag_fill_to_capacity(&mut self, now_time: MoonTime, span_ms: i64) {
        let now_ms = now_time.unix_millis();
        let span_ms = span_ms.max(1);
        let price_anchor = self.diag_price_anchor();
        let futures_rows = diag_fill_timed_ring(
            &mut self.futures_trades,
            self.readers.futures_trades.as_ref(),
            now_ms,
            span_ms,
            |idx, count, time| synthetic_trade_row(idx, count, time, price_anchor),
        );
        diag_fill_timed_ring(
            &mut self.spot_trades,
            self.readers.spot_trades.as_ref(),
            now_ms,
            span_ms,
            |idx, count, time| synthetic_spot_trade_row(idx, count, time, price_anchor),
        );
        diag_fill_timed_ring(
            &mut self.liquidations,
            self.readers.liquidations.as_ref(),
            now_ms,
            span_ms,
            |idx, count, time| synthetic_liquidation_row(idx, count, time, price_anchor),
        );
        self.diag_fill_mm_orders_to_capacity(now_ms, span_ms, price_anchor);
        let last_price_rows = diag_fill_timed_ring(
            &mut self.last_prices,
            self.readers.last_prices.as_ref(),
            now_ms,
            span_ms,
            |idx, count, time| synthetic_last_price_point(idx, count, time, price_anchor),
        );
        diag_fill_timed_ring(
            &mut self.mark_prices,
            self.readers.mark_prices.as_ref(),
            now_ms,
            span_ms,
            |idx, count, time| synthetic_mark_price_point(idx, count, time, price_anchor),
        );
        diag_fill_timed_ring(
            &mut self.mini_candles,
            self.readers.mini_candles.as_ref(),
            now_ms,
            span_ms,
            |idx, count, time| synthetic_mini_candle(idx, count, time, price_anchor),
        );
        diag_fill_timed_ring(
            &mut self.candles_5m,
            self.readers.candles_5m.as_ref(),
            now_ms,
            span_ms,
            |idx, count, time| synthetic_candle_5m(idx, count, time, price_anchor),
        );

        if let Some(rows) = futures_rows {
            self.rolling_volumes = RollingTradeVolumes::default();
            for row in rows {
                self.rolling_volumes.add_trade(row);
            }
            self.rolling_volumes_publish_dirty = true;
        }
        if let Some(rows) = last_price_rows {
            self.rolling_last_price_ranges = RollingPriceRanges::default();
            for row in rows {
                self.rolling_last_price_ranges
                    .add_price(row.time, row.current);
            }
        }
        self.evicted_futures_for_compaction.clear();
        self.trade_analytics_dirty = true;
        self.last_price_analytics_dirty = true;
        self.sealed_candle_analytics_dirty = true;
        self.current_candle_analytics_dirty = true;
        self.refresh_derived_analytics(now_time);
    }

    pub(crate) fn replace_candles_5m_from_snapshot(
        &mut self,
        candles: &[Candle5mRow],
        now_time: MoonTime,
    ) {
        // Snapshot = sealed candles only (Delphi `Deep5m`; `StoreCandlesToZip`
        // serializes Deep5m, and Recalc5mCandle writes there only on seal — the
        // server does not send the in-progress `FCandle`). Push them all into
        // the ring as-is (end-stamped). Do NOT continue the last one as
        // in-progress — its period is closed; the client accumulates the current
        // period itself from the trade stream into a separate `current_candle`
        // (Delphi FCandle).
        let last_time = candles.last().map(|candle| candle.time).unwrap_or_default();
        let candles = if candles_snapshot_is_stale(last_time, now_time) {
            &[][..]
        } else {
            candles
        };
        self.current_candle = None;
        self.sealed_candle_analytics_dirty = true;
        self.current_candle_analytics_dirty = true;
        if let Some(writer) = self.candles_5m.as_mut() {
            writer.clear();
            writer.push_batch(candles);
        }
        self.refresh_derived_analytics(if now_time != MoonTime::ZERO {
            now_time
        } else {
            last_time
        });
    }

    pub(crate) fn merge_market_history_archive(
        &mut self,
        archive: &crate::commands::market_history::MarketHistoryArchive,
        now_time: MoonTime,
    ) -> crate::state::MarketHistoryApplySummary {
        let trades_trimmed = self.readers.trades_trimmed();
        let prices_trimmed = self.readers.prices_trimmed();
        // Pending evictions are part of the same prefix as already published mini-candles.
        self.compact_evicted_futures(MoonTime::MAX);
        let (futures, minis) = self.merge_futures_archive(archive);
        if let Some(entries) = &archive.heatmap {
            self.merge_heatmap(entries);
        }
        let prices = merge_retained_rows(
            &mut self.last_prices,
            self.readers.last_prices.as_ref(),
            &archive.last_prices,
            cmp_last_price,
        );
        let liquidations = merge_retained_rows(
            &mut self.liquidations,
            self.readers.liquidations.as_ref(),
            &archive.liquidations,
            cmp_trade_row,
        );

        // A chart may be much younger than the screener's rolling windows.
        // Its archive must not erase live data from before the chart opened.
        #[cfg(feature = "trade-feed")]
        let rebuild = !self.live_analytics;
        #[cfg(not(feature = "trade-feed"))]
        let rebuild = true;
        // A partial backfill can clear the reload flag while the saved bars
        // still cover more trades than the detailed tape.
        if rebuild && !trades_trimmed && !self.readers.futures_trades.as_ref().is_some_and(SeqRingReader::has_trade_bars) {
            self.rolling_volumes = RollingTradeVolumes::default();
            for row in &futures {
                self.rolling_volumes
                    .add_trade_with_quantity(*row, row.quantity());
            }
            self.rolling_volumes_publish_dirty = true;
        }
        if rebuild && !prices_trimmed && !self.readers.prices_trimmed() {
            self.rolling_last_price_ranges = RollingPriceRanges::default();
            for row in &prices {
                self.rolling_last_price_ranges
                    .add_price(row.time, row.current);
            }
        }
        self.trade_analytics_dirty = true;
        self.last_price_analytics_dirty = true;
        self.refresh_derived_analytics(now_time);

        crate::state::MarketHistoryApplySummary {
            received_trade_range: archive.futures_trades.first().zip(archive.futures_trades.last())
                .map(|(first, last)| (first.time, last.time)),
            received: crate::state::MarketHistoryCounts {
                futures_trades: archive.futures_trades.len(),
                mini_candles: archive.mini_candles.len(),
                last_prices: archive.last_prices.len(),
                liquidations: archive.liquidations.len(),
            },
            retained: crate::state::MarketHistoryCounts {
                futures_trades: futures.len(),
                mini_candles: minis,
                last_prices: prices.len(),
                liquidations: liquidations.len(),
            },
            #[cfg(any(test, feature = "diagnostics"))]
            apply_wall_micros: 0,
        }
    }

    fn merge_heatmap(&mut self, archive: &[crate::commands::market_history::HeatMapEntry]) {
        let Some(last) = archive.last() else { return };
        let (Some(orders), Some(takers)) = (&mut self.mm_orders, &mut self.mm_order_companion) else {
            return;
        };
        let mut rows = Vec::new();
        let mut addresses = Vec::new();
        let reader = self.readers.mm_orders.as_ref().unwrap();
        let capacity = reader.capacity();
        reader.copy_last(capacity, &mut rows);
        self.readers.mm_order_companion.as_ref().unwrap().copy_last(capacity, &mut addresses);

        // Both sources carry the same completed groups. Match occurrences
        // one-to-one so equal times and repeated identical groups survive.
        let mut merged;
        let pairs = if rows.is_empty() {
            archive
        } else {
            let mut overlap = std::collections::HashMap::new();
            let key = |row: &MMOrderHistoryRow, data: &MMOrderCompanionData| {
                (row.time, row.volume.to_bits(), row.q.to_bits(), data.taker)
            };
            for (row, data) in archive {
                *overlap.entry(key(row, data)).or_insert(0usize) += 1;
            }
            merged = archive.to_vec();
            for (row, data) in rows.drain(..).zip(addresses.drain(..)) {
                if let Some(n) = overlap.get_mut(&key(&row, &data)).filter(|n| **n > 0) {
                    *n -= 1;
                } else {
                    merged.push((row, data));
                }
            }
            merged.sort_by_key(|(row, _)| row.time);
            &merged
        };
        for &(row, data) in &pairs[pairs.len().saturating_sub(capacity)..] {
            rows.push(row);
            addresses.push(data);
        }
        orders.replace_batch(&rows);
        takers.replace_batch(&addresses);
        self.heatmap_end = self.heatmap_end.max(last.0.time);
    }

    // Only late arrivals overlapping a downloaded map need an identity check.
    fn already_in_heatmap(&self, row: MMOrderHistoryRow, taker: [u8; 20]) -> bool {
        let (Some(orders), Some(takers)) = (&self.readers.mm_orders, &self.readers.mm_order_companion) else {
            return false;
        };
        orders.with_last(orders.capacity(), |base| {
            takers.with_last(takers.capacity(), |data| {
                let (a, b) = base.as_slices();
                let (c, d) = data.as_slices();
                a.iter().chain(b).rev().zip(c.iter().chain(d).rev())
                    .any(|(order, address)| *order == row && address.taker == taker)
            })
        })
    }

    fn merge_futures_archive(
        &mut self, archive: &crate::commands::market_history::MarketHistoryArchive,
    ) -> (Vec<TradeHistoryRow>, usize) {
        let mut rows = Vec::new();
        let capacity = self.readers.futures_trades.as_ref().map_or(0, |reader| {
            let capacity = reader.capacity();
            reader.copy_last(capacity, &mut rows);
            capacity
        });
        let live_first = rows.iter().map(|row| row.time).min();
        let first = archive.futures_trades.iter().map(|row| row.time).min();
        let cut = first.filter(|_| capacity != 0)
            .and_then(|time| splice_trades(&mut rows, &archive.futures_trades, time, live_first));
        let skip = rows.len().saturating_sub(capacity);
        let start = if cut.is_some() { rows.get(skip).map(|r| r.time) } else { live_first };
        let (mini_count, end) = self.merge_mini_prefix(&archive.mini_candles, first, live_first, start);
        if let Some(end) = end {
            rows.retain(|row| row.time > end);
        }
        if let Some(writer) = &mut self.futures_trades {
            if cut.is_some() || end.is_some() {
                writer.replace_trades(&rows);
                rows.drain(..rows.len().saturating_sub(capacity));
            } else {
                writer.acknowledge_archive();
            }
        }
        if let Some(cut) = cut.filter(|&cut| end.is_none_or(|covered| cut > covered)) {
            self.futures_archive_end = Some(self.futures_archive_end.map_or(cut, |previous| previous.max(cut)));
        }
        (rows, mini_count)
    }

    // Both sources group evicted trades independently. Keep whole groups to
    // the left of the retained detail, preferring the archive on equal starts.
    fn merge_mini_prefix(
        &mut self, archive: &[MiniCandle], archive_first: Option<MoonTime>,
        live_first: Option<MoonTime>, start: Option<MoonTime>,
    ) -> (usize, Option<MoonTime>) {
        let (Some(writer), Some(reader)) = (&mut self.mini_candles, &self.readers.mini_candles) else {
            return (0, None);
        };
        let mut local = Vec::new();
        let capacity = reader.capacity();
        reader.copy_last(capacity, &mut local);
        let mut live = local.as_slice();
        let mut incoming = std::borrow::Cow::Borrowed(archive);
        if !incoming.is_sorted_by_key(|m| m.time) {
            incoming.to_mut().sort_by_key(|m| m.time);
        }
        let mut incoming = incoming.as_ref();
        let mut minis = Vec::with_capacity(live.len() + incoming.len());
        let mut covered = None;
        while !live.is_empty() || !incoming.is_empty() {
            let (source, first_tick) = if live.is_empty() || incoming.first().is_some_and(|m| m.time <= live[0].time) {
                (&mut incoming, archive_first)
            } else {
                (&mut live, live_first)
            };
            let group = source[0];
            if start.is_some_and(|time| group.time >= time) { break; }
            *source = &source[1..];
            if covered.is_some_and(|end| group.time <= end) { continue; }
            minis.push(group);
            covered = Some(mini_end(group, source.first().map(|m| m.time).or(first_tick)));
        }
        writer.replace_batch(&minis);
        (minis.len().min(capacity), covered.filter(|&end| start.is_some_and(|t| t <= end)))
    }

    /// Retained LastPrice row from market-price updates.
    ///
    /// The caller passes `p_last = (Bid + Ask) / 2` from `UpdateMarketsList`.
    /// Active Lib appends only for BTC markets or base-USDT markets, only when a
    /// real bid/ask was present, and only after the caller checked `pLast`.
    // parity: MoonBot MarketsU.pas:TMarket.AddFrom
    pub(crate) fn append_last_price(
        &mut self,
        current: f64,
        real_time: MoonTime,
        bid: f64,
        ask: f64,
        is_btc_market: bool,
        is_base_usdt_market: bool,
    ) -> Option<u64> {
        // F2 (sverka #14): market-price comparisons use Delphi `_epsM`, not the
        // generic `_eps` (Unit1.pas:4715-4780 profile table). pLast/bid/ask are
        // market prices.
        let eps_m = self.eps_profile.eps_m;
        if current <= eps_m
            || (bid <= eps_m && ask <= eps_m)
            || (!is_btc_market && !is_base_usdt_market)
        {
            return None;
        }
        let row = LastPricePoint {
            current: current as f32,
            time: real_time,
        };
        #[cfg(feature = "trade-feed")]
        if self.live_analytics {
            self.record_last_price(row);
            return self.last_prices.as_mut().map(|ring| ring.push(row));
        }
        let seq = self.last_prices.as_mut()?.push(row);
        self.record_last_price(row);
        Some(seq)
    }

    fn record_last_price(&mut self, row: LastPricePoint) {
        self.last_price_analytics_dirty |= self.rolling_last_price_ranges
            .add_price(row.time, row.current);
        self.last_price_received_since_refresh = true;
    }

    pub(crate) fn append_mark_price(
        &mut self,
        current: f64,
        real_time: MoonTime,
        mark_price_found: bool,
    ) -> Option<u64> {
        // F2 (sverka #14): mark price is a market price -> Delphi `_epsM`.
        if !mark_price_found || current <= self.eps_profile.eps_m {
            return None;
        }
        self.mark_prices.as_mut().map(|writer| {
            writer.push(MarkPricePoint {
                current: current as f32,
                time: real_time,
            })
        })
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessTradesStream (futures trade -> m.FuturesTrades)
    pub(crate) fn append_futures_trade(&mut self, row: TradeHistoryRow) -> Option<u64> {
        if self.futures_archive_end.is_some_and(|end| row.time <= end) {
            return None;
        }
        let seq = self.push_retained_futures_trade(row)?;
        self.record_trade(row);
        Some(seq)
    }

    fn record_trade(&mut self, row: TradeHistoryRow) {
        let quantity = row.quantity();
        self.rolling_volumes.add_trade_with_quantity(row, quantity);
        self.rolling_volumes_publish_dirty = true;
        self.trade_analytics_dirty = true;
        self.update_current_candle_from_trade(row, row.price * quantity);
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessTradesStream (futures section -> m.FuturesTrades)
    pub(crate) fn append_futures_stream_trade(
        &mut self,
        base_time: f64,
        time_delta_ms: i16,
        now_time: f64,
        price: f32,
        qty: f32,
        time_shift: &mut TradesPacketTimeShift,
    ) -> MoonTime {
        let time = time_shift.shifted_time(base_time, time_delta_ms, now_time);
        #[cfg(feature = "trade-feed")]
        if self.live_analytics {
            let row = TradeHistoryRow { time, price, qty };
            if self.futures_archive_end.is_none_or(|cut| time > cut) {
                self.push_retained_futures_trade(row);
            }
            self.record_trade(row);
            return time;
        }
        self.append_futures_trade(TradeHistoryRow { time, price, qty });
        time
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessTradesStream (spot trade -> m.SpotTrades)
    pub(crate) fn append_spot_trade(&mut self, row: TradeHistoryRow) -> Option<u64> {
        self.spot_trades.as_mut().map(|writer| writer.push_trade(row).0)
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessTradesStream (spot section -> m.SpotTrades)
    pub(crate) fn append_spot_stream_trade(
        &mut self,
        base_time: f64,
        time_delta_ms: i16,
        now_time: f64,
        price: f32,
        qty: f32,
        time_shift: &mut TradesPacketTimeShift,
    ) -> (MoonTime, Option<u64>) {
        let time = time_shift.shifted_time(base_time, time_delta_ms, now_time);
        let seq = self.append_spot_trade(TradeHistoryRow { time, price, qty });
        (time, seq)
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessTradesStream (liq section -> m.LiqOrders)
    pub(crate) fn append_liquidation(&mut self, row: TradeHistoryRow) -> Option<u64> {
        self.liquidations.as_mut().map(|writer| writer.push(row))
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessTradesStream (liq section -> m.LiqOrders)
    pub(crate) fn append_liquidation_stream(
        &mut self,
        base_time: f64,
        time_delta_ms: i16,
        now_time: f64,
        price: f32,
        qty: f32,
        time_shift: &mut TradesPacketTimeShift,
    ) -> (MoonTime, Option<u64>) {
        let time = time_shift.shifted_time(base_time, time_delta_ms, now_time);
        let seq = self.append_liquidation(TradeHistoryRow { time, price, qty });
        (time, seq)
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessTradesStream (m.MMOrders.Add(MMOrder, moData))
    pub(crate) fn append_mm_order_with_companion(
        &mut self,
        row: MMOrderHistoryRow,
        companion: Option<MMOrderCompanionData>,
    ) -> Option<u64> {
        let seq = self.mm_orders.as_mut().map(|writer| writer.push(row))?;
        if let Some(writer) = self.mm_order_companion.as_mut() {
            if let Some(companion) = companion {
                writer.push(companion);
            } else {
                writer.push_default_lazy();
            }
        }
        Some(seq)
    }

    // parity: MoonBot MoonProtoEngine.pas:ProcessTradesStream (MMOrders section + HLAddressColor)
    pub(crate) fn append_mm_stream_order(
        &mut self,
        base_time: f64,
        time_delta_ms: i16,
        now_time: f64,
        vol: f32,
        q: f32,
        taker: Option<[u8; 20]>,
        time_shift: &mut TradesPacketTimeShift,
    ) -> (MoonTime, Option<u64>) {
        let time = time_shift.shifted_time(base_time, time_delta_ms, now_time);
        let row = MMOrderHistoryRow { time, volume: vol.into(), q: q.into() };
        if time <= self.heatmap_end && taker.is_some_and(|t| self.already_in_heatmap(row, t)) {
            return (time, None);
        }
        let companion = taker.map(|taker| MMOrderCompanionData { taker, color: hl_address_color(taker) });
        let seq = self.append_mm_order_with_companion(row, companion);
        (time, seq)
    }

    /// Fold detailed futures rows evicted from `SeqRing` into retained
    /// `TMiniCandle` rows. StoreWorker should call this from its periodic
    /// derived-state tick.
    // parity: MoonBot MarketsU.pas:TMarket.ResizeOrdersHistory
    pub(crate) fn compact_evicted_futures(&mut self, now_time: MoonTime) -> usize {
        if self.evicted_futures_for_compaction.is_empty() {
            return 0;
        }
        let last_mini_time =
            last_mini_time(self.readers.mini_candles.as_ref()).unwrap_or(MoonTime::MIN);
        compact_trades_to_mini_candles(
            &self.evicted_futures_for_compaction,
            last_mini_time,
            now_time,
            &mut self.mini_scratch,
        );
        let mut appended = 0usize;
        if let Some(writer) = self.mini_candles.as_mut() {
            for &candle in &self.mini_scratch {
                writer.push(candle);
                appended += 1;
            }
        }
        self.evicted_futures_for_compaction.clear();
        self.mini_scratch.clear();
        appended
    }

    #[cfg(test)]
    pub(crate) fn pending_evicted_futures_for_compaction(&self) -> usize {
        self.evicted_futures_for_compaction.len()
    }

    fn push_retained_futures_trade(&mut self, row: TradeHistoryRow) -> Option<u64> {
        if let Some(writer) = self.futures_trades.as_mut() {
            let (seq, evicted) = writer.push_trade(row);
            if let Some(evicted) = evicted {
                self.evicted_futures_for_compaction.push(evicted);
            }
            Some(seq)
        } else {
            None
        }
    }

    #[cfg(any(test, feature = "diagnostics"))]
    fn diag_price_anchor(&self) -> f32 {
        diag_last_reader_price(self.readers.last_prices.as_ref(), |row| row.current)
            .or_else(|| {
                diag_last_reader_price(self.readers.mark_prices.as_ref(), |row| row.current)
            })
            .or_else(|| {
                diag_last_reader_price(self.readers.futures_trades.as_ref(), |row| row.price)
            })
            .or_else(|| diag_last_reader_price(self.readers.spot_trades.as_ref(), |row| row.price))
            .or_else(|| {
                self.current_candle
                    .and_then(|row| valid_diag_price(row.close))
            })
            .or_else(|| diag_last_reader_price(self.readers.candles_5m.as_ref(), |row| row.close))
            .or_else(|| {
                diag_last_reader_price(self.readers.mini_candles.as_ref(), |row| {
                    (row.min_price + row.max_price) * 0.5
                })
            })
            .unwrap_or(100.0)
    }

    #[cfg(any(test, feature = "diagnostics"))]
    fn diag_fill_mm_orders_to_capacity(&mut self, now_ms: i64, span_ms: i64, price_base: f32) {
        let (Some(writer), Some(reader)) =
            (self.mm_orders.as_mut(), self.readers.mm_orders.as_ref())
        else {
            return;
        };
        let capacity = reader.capacity();
        if capacity == 0 {
            return;
        }

        let mut existing_orders = Vec::new();
        reader.copy_last(capacity, &mut existing_orders);
        if existing_orders.len() >= capacity {
            return;
        }

        let mut existing_companions = Vec::new();
        if let Some(companion_reader) = self.readers.mm_order_companion.as_ref() {
            companion_reader.copy_last(capacity, &mut existing_companions);
        }
        if existing_companions.len() < existing_orders.len() {
            existing_companions.resize(existing_orders.len(), MMOrderCompanionData::default());
        }

        let fill = capacity - existing_orders.len();
        let end_ms = existing_orders
            .first()
            .map(|row| row.seq_ring_time_ms().saturating_sub(1))
            .unwrap_or(now_ms);
        let mut orders = Vec::with_capacity(capacity);
        let mut companions = Vec::with_capacity(capacity);
        for idx in 0..fill {
            let time = diag_synthetic_time(end_ms, span_ms, idx, fill);
            orders.push(synthetic_mm_order_row(idx, fill, time, price_base));
            companions.push(synthetic_mm_companion(idx));
        }
        orders.extend_from_slice(&existing_orders);
        companions.extend_from_slice(&existing_companions[..existing_orders.len()]);

        writer.clear();
        writer.push_batch(&orders);
        if let Some(companion_writer) = self.mm_order_companion.as_mut() {
            companion_writer.clear();
            companion_writer.push_batch(&companions);
        }
    }
}

fn merge_retained_rows<T, F>(
    writer: &mut Option<SeqRingWriter<T>>,
    reader: Option<&SeqRingReader<T>>,
    archive: &[T],
    compare: F,
) -> Vec<T>
where
    T: crate::state::seq_ring::SeqRingRow,
    F: Fn(&T, &T) -> Ordering,
{
    let (Some(writer), Some(reader)) = (writer.as_mut(), reader) else {
        return Vec::new();
    };
    let capacity = reader.capacity();
    let mut rows = Vec::with_capacity(archive.len().saturating_add(capacity));
    rows.extend_from_slice(archive);
    let mut live = Vec::new();
    reader.copy_last(capacity, &mut live);
    rows.extend_from_slice(&live);
    rows.sort_unstable_by(&compare);
    rows.dedup_by(|left, right| compare(left, right) == Ordering::Equal);
    writer.replace_batch(&rows);
    if rows.len() > capacity {
        rows.drain(..rows.len() - capacity);
    }
    rows
}

fn cmp_trade_row(left: &TradeHistoryRow, right: &TradeHistoryRow) -> Ordering {
    left.time
        .cmp(&right.time)
        .then_with(|| left.price.to_bits().cmp(&right.price.to_bits()))
        .then_with(|| left.qty.to_bits().cmp(&right.qty.to_bits()))
}

// A mini starts at its first trade. Its source's next group or first raw
// trade bounds the end even when the five-second group was cut short.
fn mini_end(group: MiniCandle, next: Option<MoonTime>) -> MoonTime {
    if group.cnt <= 1 { return group.time; }
    let mut end = group.time.unix_millis().saturating_add(MINI_CANDLE_SPLIT_MS);
    if let Some(next) = next {
        end = end.min(next.unix_millis().saturating_sub(1));
    }
    MoonTime::from_unix_millis(end).max(group.time)
}

fn splice_trades(
    rows: &mut Vec<TradeHistoryRow>, archive: &[TradeHistoryRow], first: MoonTime, live_first: Option<MoonTime>,
) -> Option<MoonTime> {
    let last = archive.iter().map(|row| row.time).max()?;
    let mut cut = last;
    if let Some(start) = live_first.filter(|&start| start <= last && rows.iter().any(|row| row.time >= last)) {
        // Keep a live tail only where it exists; a newly selected pair may have less than 1s.
        cut = MoonTime::from_unix_millis(last.unix_millis().saturating_sub(ARCHIVE_LIVE_TAIL_MS)
            .max(start.unix_millis().saturating_sub(1)));
    }
    if cut < first { return None; }
    // Select whole time regions. Equal-time rows all come from the same input.
    rows.retain(|row| row.time < first || row.time > cut);
    rows.extend(archive.iter().copied().filter(|row| row.time <= cut));
    rows.sort_by_key(|row| row.time);
    Some(cut)
}

fn cmp_last_price(left: &LastPricePoint, right: &LastPricePoint) -> Ordering {
    left.time
        .cmp(&right.time)
        .then_with(|| left.current.to_bits().cmp(&right.current.to_bits()))
}

pub(crate) fn candles_snapshot_is_stale(last_time: MoonTime, now_time: MoonTime) -> bool {
    if last_time == MoonTime::ZERO || now_time == MoonTime::ZERO {
        return false;
    }
    (now_time.unix_millis() - last_time.unix_millis()).abs() > STALE_CANDLES_SNAPSHOT_MS
}

fn optional_ring<T>(capacity: usize) -> (Option<SeqRingWriter<T>>, Option<SeqRingReader<T>>)
where
    T: crate::state::seq_ring::SeqRingRow,
{
    if capacity == 0 {
        return (None, None);
    }
    let (writer, reader) =
        SeqRingWriter::<T>::new(capacity).expect("capacity was checked before creating SeqRing");
    (Some(writer), Some(reader))
}

fn warm_optional_ring<T>(writer: &mut Option<SeqRingWriter<T>>, page_size: usize) -> usize
where
    T: crate::state::seq_ring::SeqRingRow,
{
    writer
        .as_mut()
        .map_or(0, |writer| writer.warm_up_pages(page_size))
}

fn last_mini_time(reader: Option<&SeqRingReader<MiniCandle>>) -> Option<MoonTime> {
    let reader = reader?;
    let mut out = Vec::new();
    reader.copy_last(1, &mut out);
    out.first().map(|row| row.time)
}

#[cfg(any(test, feature = "diagnostics"))]
fn diag_fill_timed_ring<T, F>(
    writer: &mut Option<SeqRingWriter<T>>,
    reader: Option<&SeqRingReader<T>>,
    now_ms: i64,
    span_ms: i64,
    make_row: F,
) -> Option<Vec<T>>
where
    T: SeqRingRow + SeqRingTimedRow,
    F: Fn(usize, usize, MoonTime) -> T,
{
    let (Some(writer), Some(reader)) = (writer.as_mut(), reader) else {
        return None;
    };
    let capacity = reader.capacity();
    if capacity == 0 {
        return Some(Vec::new());
    }

    let mut existing = Vec::new();
    reader.copy_last(capacity, &mut existing);
    if existing.len() >= capacity {
        return Some(existing);
    }

    let fill = capacity - existing.len();
    let end_ms = existing
        .first()
        .map(|row| row.seq_ring_time_ms().saturating_sub(1))
        .unwrap_or(now_ms);
    let mut rows = Vec::with_capacity(capacity);
    for idx in 0..fill {
        let time = diag_synthetic_time(end_ms, span_ms, idx, fill);
        rows.push(make_row(idx, fill, time));
    }
    rows.extend_from_slice(&existing);

    writer.clear();
    writer.push_batch(&rows);
    Some(rows)
}

#[cfg(any(test, feature = "diagnostics"))]
fn diag_synthetic_time(end_ms: i64, span_ms: i64, idx: usize, count: usize) -> MoonTime {
    let start_ms = end_ms.saturating_sub(span_ms);
    let offset = if count <= 1 {
        0
    } else {
        ((span_ms as i128) * (idx as i128) / ((count - 1) as i128)) as i64
    };
    MoonTime::from_unix_millis(start_ms.saturating_add(offset))
}

#[cfg(any(test, feature = "diagnostics"))]
fn valid_diag_price(price: f32) -> Option<f32> {
    if price.is_finite() && price > 0.0 {
        Some(price)
    } else {
        None
    }
}

#[cfg(any(test, feature = "diagnostics"))]
fn diag_last_reader_price<T, F>(reader: Option<&SeqRingReader<T>>, price: F) -> Option<f32>
where
    T: SeqRingRow,
    F: Fn(&T) -> f32,
{
    let reader = reader?;
    let mut rows = Vec::new();
    reader.copy_last(1, &mut rows);
    rows.first().and_then(|row| valid_diag_price(price(row)))
}

#[cfg(any(test, feature = "diagnostics"))]
fn synthetic_price(idx: usize, count: usize, base: f32) -> f32 {
    let base = valid_diag_price(base).unwrap_or(100.0);
    let progress = if count <= 1 {
        1.0
    } else {
        idx as f32 / (count - 1) as f32
    };
    let trend = (progress - 1.0) * 0.003;
    let wave = ((idx % 17) as f32 - 8.0) * 0.00025;
    (base * (1.0 + trend + wave)).max(f32::MIN_POSITIVE)
}

#[cfg(any(test, feature = "diagnostics"))]
fn synthetic_trade_row(
    idx: usize,
    count: usize,
    time: MoonTime,
    price_base: f32,
) -> TradeHistoryRow {
    let price = synthetic_price(idx, count, price_base);
    let qty = 0.01 + (idx % 13) as f32 * 0.0025;
    TradeHistoryRow {
        time,
        price,
        qty: if idx % 2 == 0 { qty } else { -qty },
    }
}

#[cfg(any(test, feature = "diagnostics"))]
fn synthetic_spot_trade_row(
    idx: usize,
    count: usize,
    time: MoonTime,
    price_base: f32,
) -> TradeHistoryRow {
    let mut row = synthetic_trade_row(idx, count, time, price_base);
    row.price *= 1.0003;
    row
}

#[cfg(any(test, feature = "diagnostics"))]
fn synthetic_liquidation_row(
    idx: usize,
    count: usize,
    time: MoonTime,
    price_base: f32,
) -> TradeHistoryRow {
    let mut row = synthetic_trade_row(idx, count, time, price_base);
    row.price *= 0.9991;
    row.qty *= 3.0;
    row
}

#[cfg(any(test, feature = "diagnostics"))]
fn synthetic_mm_order_row(
    idx: usize,
    count: usize,
    time: MoonTime,
    price_base: f32,
) -> MMOrderHistoryRow {
    let q = 1.0 + (idx % 11) as f64 * 0.25;
    MMOrderHistoryRow {
        time,
        volume: synthetic_price(idx, count, price_base) as f64,
        q: if idx % 2 == 0 { q } else { -q },
    }
}

#[cfg(any(test, feature = "diagnostics"))]
fn synthetic_mm_companion(idx: usize) -> MMOrderCompanionData {
    let mut taker = [0u8; 20];
    for (byte_idx, byte) in taker.iter_mut().enumerate() {
        *byte = (idx as u8).wrapping_mul(31).wrapping_add(byte_idx as u8);
    }
    MMOrderCompanionData {
        taker,
        color: hl_address_color(taker),
    }
}

#[cfg(any(test, feature = "diagnostics"))]
fn synthetic_last_price_point(
    idx: usize,
    count: usize,
    time: MoonTime,
    price_base: f32,
) -> LastPricePoint {
    LastPricePoint {
        current: synthetic_price(idx, count, price_base),
        time,
    }
}

#[cfg(any(test, feature = "diagnostics"))]
fn synthetic_mark_price_point(
    idx: usize,
    count: usize,
    time: MoonTime,
    price_base: f32,
) -> MarkPricePoint {
    MarkPricePoint {
        current: synthetic_price(idx, count, price_base) * 1.0002,
        time,
    }
}

#[cfg(any(test, feature = "diagnostics"))]
fn synthetic_mini_candle(idx: usize, count: usize, time: MoonTime, price_base: f32) -> MiniCandle {
    let mid = synthetic_price(idx, count, price_base);
    let half_range = (mid * (0.0008 + (idx % 5) as f32 * 0.00005)).max(0.0001);
    MiniCandle {
        time,
        cnt: 1 + (idx % 17) as i32,
        min_price: mid - half_range,
        max_price: mid + half_range,
        buy_vol: 10.0 + (idx % 23) as f32,
        sell_vol: 8.0 + (idx % 19) as f32,
    }
}

#[cfg(any(test, feature = "diagnostics"))]
fn synthetic_candle_5m(idx: usize, count: usize, time: MoonTime, price_base: f32) -> Candle5mRow {
    let open = synthetic_price(idx, count, price_base);
    let close = open * if idx % 2 == 0 { 1.0004 } else { 0.9997 };
    let range = (open * 0.0009).max(0.0001);
    let high = open.max(close) + range;
    let low = open.min(close) - range;
    Candle5mRow {
        open,
        close,
        high,
        low,
        volume: 1_000.0 + (idx % 37) as f32 * 11.0,
        time,
    }
}

#[cfg(test)]
mod tests;

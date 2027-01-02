//! UTC trade bars for consumers whose time window exceeds a short chart tape.

use std::collections::VecDeque;

use super::{SeqRingReader, SeqRingState, SeqRingWriter};
use crate::state::history::TradeHistoryRow;
use crate::MoonTime;

const MINUTE_MS: i64 = 60_000;
const FIVE_MINUTES_MS: i64 = 5 * MINUTE_MS;
const MINUTE_BARS: usize = 1_000;
const FIVE_MINUTE_BARS: usize = 24 * 12 + 1; // One day of closed intervals plus the forming bar.

/// UTC buckets derived from trades, independent of the core's sealed candles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TradeBarInterval {
    Minute,
    FiveMinutes,
}

impl TradeBarInterval {
    fn millis(self) -> i64 {
        match self {
            Self::Minute => MINUTE_MS,
            Self::FiveMinutes => FIVE_MINUTES_MS,
        }
    }
}

/// One nonempty UTC interval. Volume is unsigned, in base and quote units.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TradeBar {
    pub open_time: MoonTime,
    pub open: f32,
    pub high: f32,
    pub low: f32,
    pub close: f32,
    pub volume: f32,
    pub quote_volume: f32,
}

impl TradeBar {
    fn add(&mut self, row: TradeHistoryRow) {
        self.high = self.high.max(row.price);
        self.low = self.low.min(row.price);
        self.volume += row.quantity();
        self.quote_volume += row.traded_value();
    }
}

fn fold(bars: &mut VecDeque<TradeBar>, row: TradeHistoryRow, width: i64) {
    if !row.price.is_finite() || row.price <= 0.0 {
        return;
    }
    let ms = row.unix_millis();
    let open_time = MoonTime::from_unix_millis(ms.saturating_sub(ms.rem_euclid(width)));
    let mut at = bars.len();
    if let Some(last) = bars.back_mut() {
        if last.open_time == open_time {
            last.add(row);
            last.close = row.price;
            return;
        }
        if open_time < last.open_time {
            // A late resend contributes extrema and volume, never a new close.
            at = bars.partition_point(|b| b.open_time < open_time);
            if bars[at].open_time == open_time {
                bars[at].add(row);
                return;
            }
            if at == 0 {
                return;
            }
        }
    }
    bars.insert(at, TradeBar {
        open_time, open: row.price, high: row.price, low: row.price, close: row.price,
        volume: row.quantity(), quote_volume: row.traded_value(),
    });
}

// Start aggregating only when a short tape actually loses trades. The
// screener needs 1,000 minutes and the recorder backfills a day. Fold both
// directly: summing rounded minute volumes would change five-minute data.
#[derive(Default)]
pub(super) struct TradeBars {
    minutes: VecDeque<TradeBar>,
    five_minutes: VecDeque<TradeBar>,
    oldest: MoonTime,
}

impl TradeBars {
    fn bars(&self, interval: TradeBarInterval) -> &VecDeque<TradeBar> {
        match interval {
            TradeBarInterval::Minute => &self.minutes,
            TradeBarInterval::FiveMinutes => &self.five_minutes,
        }
    }

    fn from_rows<'a>(rows: impl Iterator<Item = &'a TradeHistoryRow>, oldest: MoonTime) -> Box<Self> {
        let mut bars = Box::new(Self { oldest, ..Default::default() });
        for &row in rows {
            bars.push(row);
        }
        bars
    }

    fn push(&mut self, row: TradeHistoryRow) {
        fold(&mut self.minutes, row, MINUTE_MS);
        fold(&mut self.five_minutes, row, FIVE_MINUTES_MS);
        if self.minutes.len() > MINUTE_BARS {
            self.minutes.pop_front();
        }
        if self.five_minutes.len() > FIVE_MINUTE_BARS {
            self.five_minutes.pop_front();
        }
    }

    fn merge(&mut self, rows: &[TradeHistoryRow]) {
        // Replace whole overlapping buckets. If the archive starts partway
        // through a bucket already covered live, retain that complete bar.
        let first = rows[0].unix_millis();
        for (bars, width, count) in [
            (&mut self.minutes, MINUTE_MS, MINUTE_BARS),
            (&mut self.five_minutes, FIVE_MINUTES_MS, FIVE_MINUTE_BARS),
        ] {
            let start = first.saturating_sub(first.rem_euclid(width));
            let keep = bars.partition_point(|b| b.open_time.unix_millis() < first);
            bars.truncate(keep);
            let skip = if bars.back().is_some_and(|b| b.open_time.unix_millis() == start) {
                rows.partition_point(|row| row.unix_millis() < start.saturating_add(width))
            } else {
                0
            };
            for &row in &rows[skip..] {
                fold(bars, row, width);
                if bars.len() > count {
                    bars.pop_front();
                }
            }
        }
    }
}

impl SeqRingState<TradeHistoryRow> {
    fn start_bars(&mut self) {
        let (a, b) = self.slices(self.bounds().oldest_seq, self.next_seq);
        self.trade_bars = Some(TradeBars::from_rows(a.iter().chain(b), a[0].time));
    }
}

impl SeqRingWriter<TradeHistoryRow> {
    #[inline]
    pub(crate) fn push_trade(&mut self, row: TradeHistoryRow) -> (u64, Option<TradeHistoryRow>) {
        let mut state = self.inner.state.write();
        if state.short && state.len == state.capacity && state.trade_bars.is_none() {
            state.start_bars();
        }
        // Drop the extra bars when normal full-depth eviction resumes.
        if state.trade_bars.is_some() && !state.short && state.len == state.capacity {
            state.trade_bars = None;
        }
        if let Some(bars) = &mut state.trade_bars {
            bars.push(row);
        }
        self.push_locked(&mut state, row)
    }

    pub(crate) fn resize_trades(&mut self, normal: usize, limit: usize, compact: Option<&mut Vec<TradeHistoryRow>>) {
        let mut state = self.inner.state.write();
        if state.len > limit {
            if state.trade_bars.is_none() {
                state.start_bars();
            }
            if let Some(out) = compact {
                let (a, b) = state.slices(state.bounds().oldest_seq, state.next_seq - limit as u64);
                out.extend_from_slice(a);
                out.extend_from_slice(b);
            }
        }
        state.resize(normal, limit, &self.inner.warm_range);
    }

    pub(crate) fn acknowledge_archive(&mut self) {
        let mut state = self.inner.state.write();
        if !state.short {
            state.trimmed = false;
        }
    }

    pub(crate) fn replace_trades(&mut self, rows: &[TradeHistoryRow]) {
        let mut state = self.inner.state.write();
        if let Some(first) = rows.first() {
            if state.trade_bars.as_ref().is_some_and(|bars| first.time <= bars.oldest) {
                state.trade_bars = None;
            }
            if let Some(bars) = &mut state.trade_bars {
                bars.merge(rows);
            } else if state.short && rows.len() > state.capacity {
                state.trade_bars = Some(TradeBars::from_rows(rows.iter(), first.time));
            }
        }
        self.replace_locked(&mut state, rows);
    }
}

impl SeqRingReader<TradeHistoryRow> {
    pub(crate) fn has_trade_bars(&self) -> bool {
        self.inner.state.read().trade_bars.is_some()
    }

    /// Copy the latest precomputed UTC bar only if it contains `now`.
    /// Returns `None` when the tape has no saved bars or this interval is empty.
    /// No scan or allocation. Read at capture time. Passing an earlier `now`
    /// cannot undo trades already incorporated into the bar.
    pub fn cached_current_utc_bar(&self, interval: TradeBarInterval, now: MoonTime) -> Option<TradeBar> {
        let state = self.inner.state.read();
        let bar = state.trade_bars.as_ref()?.bars(interval).back()?;
        let age = now.unix_millis().checked_sub(bar.open_time.unix_millis())?;
        (0..interval.millis()).contains(&age).then_some(*bar)
    }

    /// Copy nonempty UTC bars from the bucket containing `from` through
    /// the forming bar. Returns the start of trade coverage so a recorder
    /// can reject a partial leading interval. Reuse `out` across markets.
    pub fn copy_utc_bars(
        &self, interval: TradeBarInterval, from: MoonTime, out: &mut VecDeque<TradeBar>,
    ) -> Option<MoonTime> {
        out.clear();
        let state = self.inner.state.read();
        let width = interval.millis();
        let start = from.unix_millis().saturating_sub(from.unix_millis().rem_euclid(width));
        if let Some(saved) = &state.trade_bars {
            let bars = saved.bars(interval);
            let idx = bars.partition_point(|b| b.open_time.unix_millis() < start);
            out.extend(bars.range(idx..).copied());
            return Some(saved.oldest.max(bars.front()?.open_time));
        }
        let (a, b) = state.slices(state.bounds().oldest_seq, state.next_seq);
        for &row in a.iter().chain(b) {
            if row.unix_millis() >= start {
                fold(out, row, width);
            }
        }
        Some(a.first()?.time)
    }
}

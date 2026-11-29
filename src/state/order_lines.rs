//! On-demand snapshots of the core's existing chart lines. No history cache or retention policy.

use crate::{BaseCurrency, ExchangeCode, MoonTime, OrderType};
use crate::commands::chunked_response::{ChunkedResponseAggregator, ChunkedResponseResult};
use crate::commands::order_lines::OrderLinesPage;
use std::collections::HashMap;
use std::io::{self, Read};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// UTC coordinate in the core's original order-line geometry.
pub type OrderLinePoint = super::ReportTracePoint;

/// Main horizontal order segment retained by the core's chart.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderLineSegment {
    pub order_uid: Option<u64>,
    pub native_order_id: i64,
    pub market: String,
    pub exchange: ExchangeCode,
    pub base_currency: BaseCurrency,
    pub order_type: OrderType,
    pub is_closed: bool,
    pub canceled: bool,
    pub is_short: bool,
    pub create_time: MoonTime,
    /// An open segment extends to the chart's current time.
    pub close_time: Option<MoonTime>,
    pub mean_price: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderLine {
    /// Core chart-object ID. Imported figures can share an ID; replace snapshots instead of merging by this field.
    pub line_id: u64,
    /// Live MoonProto order UID when the core has linked this line to a protocol order.
    pub order_uid: Option<u64>,
    /// Core's native order-leg identity, separate from the live protocol UID.
    pub native_order_id: i64,
    pub market: String,
    pub exchange: ExchangeCode,
    pub base_currency: BaseCurrency,
    pub order_type: OrderType,
    pub stop_price: f64,
    pub stop_time: MoonTime,
    pub points: Arc<[OrderLinePoint]>,
    /// Current unconfirmed move endpoint, separate from the confirmed geometry.
    pub temporary_point: Option<OrderLinePoint>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderLinesTicket {
    pub request_id: u64,
    /// `None` requests all markets currently held by the core.
    pub market: Option<String>,
}

#[derive(Debug, Clone)]
pub enum OrderLinesEvent {
    /// Complete requested snapshot. An empty list is a successful empty snapshot.
    Ready {
        ticket: OrderLinesTicket,
        lines: Arc<[OrderLine]>,
        /// `None` means the response includes figures only; `Some([])` is a known empty segment set.
        segments: Option<Arc<[OrderLineSegment]>>,
    },
    /// No partial snapshot is published if a page is missing or malformed.
    Failed { ticket: OrderLinesTicket, error: String },
}

struct PendingLines {
    ticket: OrderLinesTicket,
    deadline: Instant,
    chunks: ChunkedResponseAggregator,
}

#[derive(Default)]
pub(crate) struct OrderLineRequests {
    pending: HashMap<u64, PendingLines>,
}

fn timeout() -> Duration {
    Duration::from_millis(crate::api_pending::DEFAULT_PENDING_TIMEOUT_MS as u64)
}

impl OrderLineRequests {
    pub(crate) fn on_progress(&mut self, uid: u64, at: Instant) {
        if let Some(pending) = self.pending.get_mut(&uid) { pending.deadline = pending.deadline.max(at + timeout()); }
    }

    pub(crate) fn begin(&mut self, ticket: OrderLinesTicket, now: Instant) {
        self.pending.insert(ticket.request_id, PendingLines {
            ticket, deadline: now + timeout(), chunks: ChunkedResponseAggregator::new("OrderLines"),
        });
    }

    pub(crate) fn fail(&mut self, uid: u64, error: &str) -> Option<crate::Event> {
        self.pending.remove(&uid).map(|pending| crate::Event::OrderLines(OrderLinesEvent::Failed {
            ticket: pending.ticket, error: error.to_owned(),
        }))
    }

    pub(crate) fn on_page(&mut self, page: OrderLinesPage, now: Instant, out: &mut Vec<crate::Event>) {
        let uid = page.header.uid;
        let Some(pending) = self.pending.get_mut(&uid) else { return };
        if page.data[2..4] == [0, 0] {
            let error = String::from_utf8_lossy(&page.data[4..]);
            out.extend(self.fail(uid, &error));
            return;
        }
        match pending.chunks.on_chunk(page.data.into()) {
            ChunkedResponseResult::Ignored => {},
            ChunkedResponseResult::Stored => pending.deadline = now + timeout(),
            ChunkedResponseResult::Complete(payload) => {
                let pending = self.pending.remove(&uid).unwrap();
                let event = match parse_snapshot(payload.reader(), payload.len()) {
                    Ok(snapshot) => OrderLinesEvent::Ready {
                        ticket: pending.ticket, lines: snapshot.lines, segments: snapshot.segments,
                    },
                    Err(_) => OrderLinesEvent::Failed { ticket: pending.ticket, error: "invalid order-line snapshot".into() },
                };
                out.push(crate::Event::OrderLines(event));
            }
        }
    }

    pub(crate) fn tick(&mut self, now: Instant, mut emit: impl FnMut(crate::Event)) {
        self.pending.retain(|_, pending| {
            if now < pending.deadline { return true; }
            emit(crate::Event::OrderLines(OrderLinesEvent::Failed {
                ticket: pending.ticket.clone(), error: "order-line snapshot timed out".into(),
            }));
            false
        });
    }
}

fn bytes<const N: usize>(r: &mut impl Read) -> io::Result<[u8; N]> {
    let mut value = [0; N];
    r.read_exact(&mut value)?;
    Ok(value)
}

fn invalid() -> io::Error { io::ErrorKind::InvalidData.into() }

struct LineSnapshot {
    lines: Arc<[OrderLine]>,
    segments: Option<Arc<[OrderLineSegment]>>,
}

fn parse_snapshot(reader: impl Read, size: usize) -> io::Result<LineSnapshot> {
    let mut r = reader.take(size as u64);
    let version = bytes::<1>(&mut r)?[0];
    if !matches!(version, 1 | 2) { return Err(invalid()); }
    let exchange = ExchangeCode::from_byte(bytes::<1>(&mut r)?[0]);
    let base_currency = BaseCurrency::from_byte(bytes::<1>(&mut r)?[0]);
    let count = u32::from_le_bytes(bytes(&mut r)?) as usize;
    let min_record_size = if version == 1 { 46 } else { 44 };
    if count as u64 > r.limit() / min_record_size { return Err(invalid()); }
    let mut lines = Vec::new();
    let mut segments = Vec::new();
    for _ in 0..count {
        let len = bytes::<1>(&mut r)?[0] as usize;
        let mut name = vec![0; len];
        r.read_exact(&mut name)?;
        let market = String::from_utf8(name).map_err(|_| invalid())?;
        let kind = if version == 1 { 1 } else { bytes::<1>(&mut r)?[0] };
        if kind == 0 {
            let uid = u64::from_le_bytes(bytes(&mut r)?);
            let native_order_id = i64::from_le_bytes(bytes(&mut r)?);
            let order_type = OrderType::from_byte(bytes::<1>(&mut r)?[0]);
            let flags = bytes::<1>(&mut r)?[0];
            let create_time = MoonTime::from_unix_millis(i64::from_le_bytes(bytes(&mut r)?));
            let close_ms = i64::from_le_bytes(bytes(&mut r)?);
            let mean_price = f64::from_le_bytes(bytes(&mut r)?);
            segments.push(OrderLineSegment {
                order_uid: (uid != 0).then_some(uid), native_order_id, market, exchange, base_currency, order_type,
                is_closed: flags & 1 != 0, canceled: flags & 2 != 0, is_short: flags & 4 != 0,
                create_time, close_time: (close_ms != 0).then(|| MoonTime::from_unix_millis(close_ms)), mean_price,
            });
            continue;
        }
        if kind != 1 { return Err(invalid()); }
        let line_id = u64::from_le_bytes(bytes(&mut r)?);
        let uid = u64::from_le_bytes(bytes(&mut r)?);
        let native_order_id = i64::from_le_bytes(bytes(&mut r)?);
        let order_type = OrderType::from_byte(bytes::<1>(&mut r)?[0]);
        let stop_price = f64::from_le_bytes(bytes(&mut r)?);
        let stop_time = MoonTime::from_unix_millis(i64::from_le_bytes(bytes(&mut r)?));
        let point_count = u32::from_le_bytes(bytes(&mut r)?) as usize;
        if point_count as u64 > r.limit() / 16 { return Err(invalid()); }
        let mut points = Vec::with_capacity(point_count);
        for _ in 0..point_count {
            let raw = bytes::<16>(&mut r)?;
            points.push(OrderLinePoint {
                time: MoonTime::from_unix_millis(i64::from_le_bytes(raw[..8].try_into().unwrap())),
                price: f64::from_le_bytes(raw[8..].try_into().unwrap()),
            });
        }
        let temporary_point = if version == 1 { None } else {
            match bytes::<1>(&mut r)?[0] {
                0 => None,
                1 => Some(OrderLinePoint {
                    time: MoonTime::from_unix_millis(i64::from_le_bytes(bytes(&mut r)?)),
                    price: f64::from_le_bytes(bytes(&mut r)?),
                }),
                _ => return Err(invalid()),
            }
        };
        lines.push(OrderLine { line_id, order_uid: (uid != 0).then_some(uid), native_order_id,
            market, exchange, base_currency, order_type, stop_price, stop_time, points: points.into(), temporary_point });
    }
    if r.limit() != 0 { return Err(invalid()); }
    Ok(LineSnapshot { lines: lines.into(), segments: (version == 2).then(|| segments.into()) })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::trade::TradeCommand;

    fn ticket(uid: u64, market: Option<&str>) -> OrderLinesTicket {
        OrderLinesTicket { request_id: uid, market: market.map(str::to_owned) }
    }

    fn page(uid: u64, index: usize, total: usize, data: &[u8]) -> OrderLinesPage {
        let mut wire = vec![58, 4, 0];
        wire.extend_from_slice(&uid.to_le_bytes());
        wire.extend_from_slice(&(index as u16).to_le_bytes());
        wire.extend_from_slice(&(total as u16).to_le_bytes());
        wire.extend_from_slice(data);
        let Some(TradeCommand::OrderLinesPage(page)) = TradeCommand::parse(&wire) else { panic!("page parse"); };
        page
    }

    #[test]
    fn core_geometry_survives_reordered_duplicate_pages_and_preserves_identity() {
        let raw = include_bytes!("../../tests/fixtures/order-lines-snapshot.bin");
        let parts: Vec<_> = raw.chunks(13).collect();
        let now = Instant::now();
        let mut requests = OrderLineRequests::default();
        requests.begin(ticket(11, Some("BTCUSDT")), now);
        let mut out = Vec::new();
        for index in (0..parts.len()).rev() {
            requests.on_page(page(11, index, parts.len(), parts[index]), now, &mut out);
            requests.on_page(page(11, index, parts.len(), parts[index]), now, &mut out);
        }
        let [crate::Event::OrderLines(OrderLinesEvent::Ready { ticket: received, lines, segments })] = out.as_slice()
            else { panic!("{out:?}"); };
        assert_eq!(received, &ticket(11, Some("BTCUSDT")));
        assert!(segments.is_none());
        assert_eq!(lines.len(), 1);
        let line = &lines[0];
        assert_eq!((line.line_id, line.order_uid, line.native_order_id), (100, Some(200), 300));
        assert_eq!(line.market, "BTCUSDT");
        assert_eq!(line.points.len(), 7);
        assert!(line.temporary_point.is_none());
        assert_eq!(line.points[0].time.unix_millis(), 1_800_000_000_123);
        assert_eq!(line.points[0].price, 123.456789012345);
        assert_eq!(line.points[6].price, 125.25);
        assert!(requests.pending.is_empty());
    }

    #[test]
    fn one_and_all_requests_are_independent_and_empty_is_successful() {
        let now = Instant::now();
        let mut requests = OrderLineRequests::default();
        requests.begin(ticket(1, None), now);
        requests.begin(ticket(2, Some("BTCUSDT")), now);
        let mut out = Vec::new();
        requests.on_page(page(2, 0, 1, include_bytes!("../../tests/fixtures/order-lines-snapshot.bin")), now, &mut out);
        requests.on_page(page(1, 0, 1, &[1, 4, 1, 0, 0, 0, 0]), now, &mut out);
        assert!(matches!(&out[0], crate::Event::OrderLines(OrderLinesEvent::Ready { ticket, lines, .. })
            if ticket.request_id == 2 && lines.len() == 1));
        assert!(matches!(&out[1], crate::Event::OrderLines(OrderLinesEvent::Ready { ticket, lines, .. })
            if ticket.market.is_none() && lines.is_empty()));
    }

    #[test]
    fn imported_lines_with_the_same_id_keep_both_geometries() {
        let fixture = include_bytes!("../../tests/fixtures/order-lines-snapshot.bin");
        let mut raw = fixture.to_vec();
        raw[3..7].copy_from_slice(&2u32.to_le_bytes());
        raw.extend_from_slice(&fixture[7..]);
        let end = raw.len();
        raw[end - 8..].copy_from_slice(&126.0f64.to_le_bytes());
        let lines = parse_snapshot(raw.as_slice(), raw.len()).unwrap().lines;
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0].line_id, lines[1].line_id);
        assert_eq!(lines[0].points.last().unwrap().price, 125.25);
        assert_eq!(lines[1].points.last().unwrap().price, 126.0);
    }

    fn segment_snapshot(uid: u64, flags: u8, closed: i64) -> Vec<u8> {
        let mut data = vec![2, 4, 1, 1, 0, 0, 0, 7];
        data.extend_from_slice(b"BTCUSDT");
        data.push(0);
        data.extend_from_slice(&uid.to_le_bytes());
        data.extend_from_slice(&300i64.to_le_bytes());
        data.extend_from_slice(&[OrderType::Buy.to_byte(), flags]);
        data.extend_from_slice(&1_800_000_000_123i64.to_le_bytes());
        data.extend_from_slice(&closed.to_le_bytes());
        data.extend_from_slice(&123.456789012345f64.to_le_bytes());
        data
    }

    #[test]
    fn simple_cancellation_survives_without_a_move_figure() {
        let data = segment_snapshot(200, 3, 1_800_000_002_123);
        let snapshot = parse_snapshot(data.as_slice(), data.len()).unwrap();
        assert!(snapshot.lines.is_empty());
        let segments = snapshot.segments.unwrap();
        assert_eq!(segments.len(), 1);
        let segment = &segments[0];
        assert_eq!((segment.order_uid, segment.native_order_id), (Some(200), 300));
        assert_eq!(segment.market, "BTCUSDT");
        assert!(segment.is_closed && segment.canceled && !segment.is_short);
        assert_eq!(segment.create_time.unix_millis(), 1_800_000_000_123);
        assert_eq!(segment.close_time.unwrap().unix_millis(), 1_800_000_002_123);
        assert_eq!(segment.mean_price, 123.456789012345);

        let data = segment_snapshot(0, 4, 0);
        let snapshot = parse_snapshot(data.as_slice(), data.len()).unwrap();
        let segments = snapshot.segments.unwrap();
        assert_eq!(segments[0].order_uid, None);
        assert!(segments[0].is_short && !segments[0].is_closed && !segments[0].canceled);
        assert_eq!(segments[0].close_time, None);
    }

    #[test]
    fn both_layers_and_temporary_endpoint_survive_reordered_pages() {
        let legacy = include_bytes!("../../tests/fixtures/order-lines-snapshot.bin");
        let mut data = include_bytes!("../../tests/fixtures/order-lines-snapshot-v2.bin").to_vec();
        let parts: Vec<_> = data.chunks(13).collect();
        let now = Instant::now();
        let mut requests = OrderLineRequests::default();
        requests.begin(ticket(1, None), now);
        let mut out = Vec::new();
        for i in (0..parts.len()).rev() {
            requests.on_page(page(1, i, parts.len(), parts[i]), now, &mut out);
            requests.on_page(page(1, i, parts.len(), parts[i]), now, &mut out);
        }
        let [crate::Event::OrderLines(OrderLinesEvent::Ready { lines, segments: Some(segments), .. })] = out.as_slice()
            else { panic!("{out:?}"); };
        assert_eq!((segments.len(), lines.len()), (1, 1));
        assert_eq!(segments[0].order_uid, lines[0].order_uid);
        assert_eq!((segments[0].order_uid, segments[0].native_order_id), (Some(200), 300));
        assert_eq!(segments[0].market, "BTCUSDT");
        assert!(segments[0].is_short && !segments[0].is_closed && !segments[0].canceled);
        assert_eq!(segments[0].mean_price, 101.25);
        assert_eq!(segments[0].create_time.unix_millis(), 1_800_000_000_000);
        assert_eq!(segments[0].close_time, None);
        let v1 = parse_snapshot(legacy.as_slice(), legacy.len()).unwrap();
        assert_eq!(lines[0].points.len(), 10);
        assert_eq!(&lines[0].points[..7], v1.lines[0].points.as_ref());
        assert_eq!(lines[0].temporary_point, Some(OrderLinePoint {
            time: MoonTime::from_unix_millis(1_800_000_003_000), price: 127.75,
        }));
        for end in 0..data.len() {
            assert!(parse_snapshot(&data[..end], end).is_err(), "cut at {end}");
        }
        let mut no_tmp = data.clone();
        no_tmp.truncate(no_tmp.len() - 16);
        *no_tmp.last_mut().unwrap() = 0;
        assert!(parse_snapshot(no_tmp.as_slice(), no_tmp.len()).unwrap().lines[0].temporary_point.is_none());
        *no_tmp.last_mut().unwrap() = 2;
        assert!(parse_snapshot(no_tmp.as_slice(), no_tmp.len()).is_err());
        data[15] = 2; // Unknown record kind cannot be skipped without its length.
        assert!(parse_snapshot(data.as_slice(), data.len()).is_err());
    }

    #[test]
    fn empty_response_distinguishes_unavailable_and_empty_main_segments() {
        for version in [1, 2] {
            let data = [version, 4, 1, 0, 0, 0, 0];
            let snapshot = parse_snapshot(data.as_slice(), data.len()).unwrap();
            assert!(snapshot.lines.is_empty());
            assert_eq!(snapshot.segments.as_deref(), (version == 2).then_some([].as_slice()));
        }
    }

    #[test]
    fn missing_page_times_out_and_duplicates_do_not_extend_the_deadline() {
        let now = Instant::now();
        let mut requests = OrderLineRequests::default();
        requests.begin(ticket(1, None), now);
        let mut out = Vec::new();
        requests.on_page(page(1, 1, 2, &[0, 0]), now, &mut out);
        requests.on_page(page(1, 1, 2, &[0, 0]), now + timeout() - Duration::from_millis(1), &mut out);
        assert!(out.is_empty());
        requests.tick(now + timeout(), |event| out.push(event));
        requests.on_page(page(1, 0, 2, &[1, 4, 1, 0, 0]), now + timeout(), &mut out);
        assert_eq!(out.len(), 1);
        assert!(matches!(out[0], crate::Event::OrderLines(OrderLinesEvent::Failed { .. })));
    }

    #[test]
    fn malformed_snapshot_or_server_error_never_publishes_partial_lines() {
        let raw = include_bytes!("../../tests/fixtures/order-lines-snapshot.bin");
        for len in 0..raw.len() { assert!(parse_snapshot(&raw[..len], len).is_err(), "length={len}"); }
        let mut requests = OrderLineRequests::default();
        let now = Instant::now();
        requests.begin(ticket(1, None), now);
        let mut out = Vec::new();
        requests.on_page(page(1, 0, 0, b"core error"), now, &mut out);
        assert!(matches!(&out[0], crate::Event::OrderLines(OrderLinesEvent::Failed { error, .. }) if error == "core error"));
    }
}

use super::*;
use crate::commands::trade::TradeCommand;

fn section(data: &mut Vec<u8>, tag: u8, body: &[u8]) {
    data.push(tag);
    data.extend_from_slice(&(body.len() as u32).to_le_bytes());
    data.extend_from_slice(body);
}

fn sample() -> Vec<u8> {
    let mut data = vec![1, 0];
    let mut trades = 2u32.to_le_bytes().to_vec();
    for (time, price, qty) in [(1000i64, 12.5f32, 3.0f32), (2000, 13.0, -0.0)] {
        trades.extend_from_slice(&time.to_le_bytes());
        trades.extend_from_slice(&price.to_le_bytes());
        trades.extend_from_slice(&qty.to_le_bytes());
    }
    section(&mut data, 0, &trades);
    let mut orders = 3u32.to_le_bytes().to_vec();
    for (id, side, flags) in [(-7i64, 1u8, 63u8), (-7, 0, 32), (0, 2, 0)] {
        orders.extend_from_slice(&id.to_le_bytes());
        orders.extend_from_slice(&[side, flags]);
        orders.extend_from_slice(&1000i64.to_le_bytes());
        orders.extend_from_slice(&0i64.to_le_bytes());
        orders.extend_from_slice(&12.125f64.to_le_bytes());
    }
    orders.extend_from_slice(&2u32.to_le_bytes());
    for id in [-7i64, 99] {
        orders.extend_from_slice(&id.to_le_bytes());
        orders.push(1);
        orders.extend_from_slice(&14.5f64.to_le_bytes());
        orders.extend_from_slice(&4000i64.to_le_bytes());
        orders.extend_from_slice(&3u32.to_le_bytes());
        for (time, price) in [(3000i64, 14.0f64), (1000, 12.0), (1000, 13.0)] {
            orders.extend_from_slice(&time.to_le_bytes());
            orders.extend_from_slice(&price.to_le_bytes());
        }
    }
    section(&mut data, 1, &orders);
    let mut candles = 2u32.to_le_bytes().to_vec();
    for time in [3000i64, 1000] {
        candles.extend_from_slice(&time.to_le_bytes());
        candles.extend_from_slice(&7i32.to_le_bytes());
        for value in [10.0f32, 15.0, 20.0, 25.0] { candles.extend_from_slice(&value.to_le_bytes()); }
    }
    section(&mut data, 2, &candles);
    let mut prices = Vec::new();
    for times in [&[1000i64, 2000][..], &[4000, 3000][..], &[][..]] {
        prices.extend_from_slice(&(times.len() as u32).to_le_bytes());
        for time in times {
            prices.extend_from_slice(&time.to_le_bytes());
            prices.extend_from_slice(&10.0f32.to_le_bytes());
        }
    }
    section(&mut data, 3, &prices);
    section(&mut data, 230, &[9, 8, 7]); // Future section is skipped without changing known sections.
    data
}

fn page_wire(uid: u64, index: u16, total: u16, data: &[u8]) -> Vec<u8> {
    let mut wire = vec![62, 4, 0];
    wire.extend_from_slice(&uid.to_le_bytes());
    wire.extend_from_slice(&index.to_le_bytes());
    wire.extend_from_slice(&total.to_le_bytes());
    wire.extend_from_slice(data);
    wire
}

fn page(uid: u64, index: u16, total: u16, data: &[u8]) -> crate::commands::order_lines::OrderLinesPage {
    let Some(TradeCommand::ReportChartPage(page)) = TradeCommand::parse(&page_wire(uid, index, total, data))
        else { panic!("page parse") };
    page
}

fn begin(requests: &mut ReportChartRequests, uid: u64, now: Instant) -> ReportChartTicket {
    let (reply, receiver) = mpsc::channel();
    requests.begin(uid, -42, reply, now);
    ReportChartTicket { request_id: uid, report_uid: -42, sections: ReportChartSections::ALL, reply: receiver }
}

#[test]
fn sections_preserve_signed_ids_prices_geometry_and_independent_time_axes() {
    let raw = sample();
    let chart = parse_chart(raw.as_slice(), raw.len(), -42).unwrap();
    assert_eq!(chart.report_uid, -42);
    let trades = chart.trades.unwrap();
    assert_eq!(trades[0].price, 12.5);
    assert_eq!(trades[0].time.unix_millis(), 1000);
    assert!(trades[0].is_buy());
    assert!(!trades[1].is_buy());
    assert_eq!(trades[1].qty.to_bits(), (-0.0f32).to_bits());
    let orders = chart.order_lines.unwrap();
    let first = &orders.segments[0];
    assert_eq!(first.native_order_id, Some(-7));
    assert!(first.is_closed && first.canceled && first.is_short && first.own_leg);
    assert_eq!(first.emulator, Some(true));
    assert_eq!(first.mean_price, 12.125);
    assert_eq!(first.close_time, None);
    assert_ne!(first.order_type, orders.segments[1].order_type);
    assert_eq!(orders.segments[1].emulator, Some(false));
    assert_eq!(orders.segments[2].native_order_id, None);
    assert_eq!(orders.segments[2].emulator, None);
    assert_eq!(orders.figures[1].native_order_id, Some(99)); // No matching main segment is valid.
    assert_eq!(orders.figures[0].stop_time.unix_millis(), 4000);
    assert_eq!(orders.figures[0].points.iter().map(|p| (p.time.unix_millis(), p.price)).collect::<Vec<_>>(),
        [(3000, 14.0), (1000, 12.0), (1000, 13.0)]);
    let candles = chart.mini_candles.unwrap();
    assert_eq!(candles.iter().map(|c| c.time.unix_millis()).collect::<Vec<_>>(), [1000, 3000]);
    assert_eq!((candles[0].cnt, candles[0].min_price, candles[0].max_price, candles[0].buy_vol, candles[0].sell_vol),
        (7, 10.0, 15.0, 20.0, 25.0));
    let prices = chart.prices.unwrap();
    assert_eq!(prices.last_price.iter().map(|p| p.time.unix_millis()).collect::<Vec<_>>(), [1000, 2000]);
    assert_eq!(prices.last_avg_price.iter().map(|p| p.time.unix_millis()).collect::<Vec<_>>(), [3000, 4000]);
    assert!(prices.mark_price.is_empty());
}

#[test]
fn absent_empty_and_unavailable_are_distinct_and_unknown_sections_are_skipped() {
    let mut raw = vec![1, 0];
    section(&mut raw, 200, &[7; 40]);
    section(&mut raw, 0, &0u32.to_le_bytes());
    let chart = parse_chart(raw.as_slice(), raw.len(), 1).unwrap();
    assert_eq!(chart.trades, Some(Vec::new()));
    assert!(chart.order_lines.is_none() && chart.mini_candles.is_none() && chart.prices.is_none());
    assert_eq!(parse_chart(&[1, 1][..], 2, 1), Err(ReportChartError::FileUnavailable));
    for raw in [&[1, 1, 0][..], &[2, 0], &[1, 3]] {
        assert_eq!(parse_chart(raw, raw.len(), 1), Err(ReportChartError::InvalidResponse));
    }
}

#[test]
fn malformed_sections_cannot_publish_partial_chart_or_allocate_by_unchecked_counts() {
    let raw = sample();
    // A cut at an exact section boundary is valid: the protocol explicitly allows omitted sections.
    let mut boundaries = vec![2];
    let mut pos = 2;
    while pos < raw.len() {
        pos += 5 + u32::from_le_bytes(raw[pos + 1..pos + 5].try_into().unwrap()) as usize;
        boundaries.push(pos);
    }
    for len in 0..raw.len() {
        if !boundaries.contains(&len) { assert!(parse_chart(&raw[..len], len, 1).is_err(), "cut {len}"); }
    }
    let mut duplicate = raw.clone();
    section(&mut duplicate, 0, &0u32.to_le_bytes());
    assert!(parse_chart(duplicate.as_slice(), duplicate.len(), 1).is_err());
    for tag in 0..4 {
        let mut invalid = vec![1, 0];
        section(&mut invalid, tag, &u32::MAX.to_le_bytes());
        assert!(parse_chart(invalid.as_slice(), invalid.len(), 1).is_err());
    }
}

#[test]
fn reversed_duplicate_pages_and_concurrent_requests_complete_once() {
    let raw = sample();
    let parts: Vec<_> = raw.chunks(13).collect();
    let now = Instant::now();
    let mut requests = ReportChartRequests::default();
    let first = begin(&mut requests, 1, now);
    let second = begin(&mut requests, 2, now);
    requests.on_page(page(2, 0, 1, &[1, 0]), now);
    for i in (0..parts.len()).rev() {
        for _ in 0..2 { requests.on_page(page(1, i as u16, parts.len() as u16, parts[i]), now); }
    }
    assert_eq!(first.try_result().unwrap().unwrap(), parse_chart(raw.as_slice(), raw.len(), -42).unwrap());
    assert!(second.try_result().unwrap().unwrap().trades.is_none());
    assert!(requests.pending.is_empty());
    assert_eq!(first.try_result(), Err(ReportChartError::Interrupted));
}

#[test]
fn progress_is_request_local_duplicates_do_not_extend_and_reconnect_releases_parts() {
    let now = Instant::now();
    let mut requests = ReportChartRequests::default();
    let first = begin(&mut requests, 1, now);
    let other = begin(&mut requests, 2, now);
    requests.on_progress(1, now + TIMEOUT - Duration::from_secs(1));
    requests.on_progress(999, now + TIMEOUT);
    requests.tick(now + TIMEOUT);
    assert_eq!(first.try_result().unwrap(), None);
    assert_eq!(other.try_result(), Err(ReportChartError::TimedOut));
    requests.on_page(page(1, 1, 2, &[0]), now + TIMEOUT);
    requests.on_page(page(1, 1, 2, &[0]), now + TIMEOUT * 2 - Duration::from_secs(1));
    requests.tick(now + TIMEOUT * 2);
    assert_eq!(first.try_result(), Err(ReportChartError::TimedOut));
    let interrupted = begin(&mut requests, 3, now);
    requests.on_page(page(3, 0, 2, &[1]), now);
    requests.interrupt();
    assert_eq!(interrupted.try_result(), Err(ReportChartError::Interrupted));
    assert!(requests.pending.is_empty());
}

#[test]
fn unavailable_and_core_queue_error_end_the_request_but_allow_a_new_attempt() {
    let now = Instant::now();
    let mut requests = ReportChartRequests::default();
    let first = begin(&mut requests, 1, now);
    requests.on_page(page(1, 0, 1, &[1, 1]), now);
    assert_eq!(first.try_result(), Err(ReportChartError::FileUnavailable));
    let next = begin(&mut requests, 2, now);
    requests.on_page(page(2, 0, 0, b"MoonProto response queue is full"), now);
    assert_eq!(next.try_result(), Err(ReportChartError::Core("MoonProto response queue is full".into())));
    let retry = begin(&mut requests, 3, now);
    requests.on_page(page(1, 0, 1, &[1, 0]), now); // Previous request cannot finish the retry.
    assert_eq!(retry.try_result().unwrap(), None);
    requests.on_page(page(3, 0, 1, &[1, 0]), now);
    assert!(retry.try_result().unwrap().is_some());
    assert!(requests.pending.is_empty());
}

#[test]
fn request_uses_signed_report_uid_and_exact_section_mask() {
    let sections = ReportChartSections::TRADES | ReportChartSections::ORDER_LINES | ReportChartSections::PRICES;
    let wire = crate::commands::report_chart::build_request(0x0102030405060708, i64::MIN, sections);
    assert_eq!(&wire[..11], &[61, 4, 0, 8, 7, 6, 5, 4, 3, 2, 1]);
    assert_eq!(&wire[11..19], &i64::MIN.to_le_bytes());
    assert_eq!(&wire[19..], &11u32.to_le_bytes());
}

#[test]
#[ignore = "requires a core-produced chart response in MOONPROTO_REPORT_CHART_FIXTURE"]
fn parse_delphi_report_chart_fixture() {
    let raw = std::fs::read(std::env::var_os("MOONPROTO_REPORT_CHART_FIXTURE").expect("fixture path")).unwrap();
    let chart = parse_chart(raw.as_slice(), raw.len(), -42).unwrap();
    let trades = chart.trades.unwrap();
    let orders = chart.order_lines.unwrap();
    let candles = chart.mini_candles.unwrap();
    let prices = chart.prices.unwrap();
    println!("DELPHI_REPORT_CHART bytes={} trades={} segments={} figures={} candles={} prices={}/{}/{}",
        raw.len(), trades.len(), orders.segments.len(), orders.figures.len(), candles.len(),
        prices.last_price.len(), prices.last_avg_price.len(), prices.mark_price.len());
    // Trading data is deliberately external to the public test tree.
    assert!(candles.windows(2).all(|pair| pair[0].time <= pair[1].time));
    for series in [&prices.last_price, &prices.last_avg_price, &prices.mark_price] {
        assert!(series.windows(2).all(|pair| pair[0].time <= pair[1].time));
    }
}

use super::*;

fn request(uid: u64) -> HistoryRequest {
    HistoryRequest { uid, strategy_id: 0xfedc_ba98_7654_3210, from_ms: 0, until_ms: 10_000, after_id: 0, offset: 0 }
}

fn begin(state: &mut StrategyHistoryRequests, uid: u64, now: Instant) -> StrategyHistoryTicket {
    let (reply, receiver) = mpsc::channel();
    state.begin(request(uid), reply, now);
    StrategyHistoryTicket { reply: receiver }
}

fn page(uid: u64, id: i64, total: u32, data: &[u8]) -> HistoryPage {
    HistoryPage { uid, status: 1, since_ms: 50, edit_id: id, at_ms: 100, total, data: data.to_vec() }
}

fn end(uid: u64) -> HistoryPage {
    HistoryPage { uid, status: 0, since_ms: 50, edit_id: 0, at_ms: 0, total: 0, data: Vec::new() }
}

#[test]
fn request_matches_delphi_v4_layout_and_registry() {
    let r = HistoryRequest { uid: 0x1234, from_ms: 100, until_ms: 200, after_id: 7, offset: 65536, ..request(0) };
    let raw = r.encode();
    assert_eq!(raw.len(), 47);
    assert_eq!(&raw[..3], &[11, 4, 0]);
    assert_eq!(&raw[3..11], &r.uid.to_le_bytes());
    assert_eq!(&raw[11..19], &r.strategy_id.to_le_bytes());
    assert_eq!(&raw[19..27], &100i64.to_le_bytes());
    assert_eq!(&raw[27..35], &200i64.to_le_bytes());
    assert_eq!(&raw[35..43], &7i64.to_le_bytes());
    assert_eq!(&raw[43..], &65536u32.to_le_bytes());
    let registry = crate::commands::registry::find_descriptor(crate::protocol::Command::Strat, 12).unwrap();
    assert_eq!(registry.name, "TStratHistoryPage");
}

#[test]
fn long_utf8_values_reverse_edits_equal_timestamps_and_duplicates() {
    let now = Instant::now();
    let mut state = StrategyHistoryRequests::default();
    let ticket = begin(&mut state, 10, now);
    let value = format!("{}\u{043d}\u{043e}\u{0447}\u{044c}", "x".repeat(65_500));
    let data = serde_json::to_vec(&serde_json::json!({"client_id":u64::MAX.to_string(),
        "changes":[{"field":"Comment","old":"","new":value}]})).unwrap();
    // Split inside one UTF-8 code point, as the core's byte-oriented substr() is allowed to do.
    let split = data.iter().position(|b| *b == 0xd0).unwrap() + 1;
    let first = page(10, 4, data.len() as u32, &data[..split]);
    let next = state.on_page(first.clone(), now).unwrap();
    assert_eq!(next.offset as usize, split);
    assert_eq!(next.after_id, 0);
    assert!(state.on_page(first, now + Duration::from_secs(2)).is_none());
    assert!(ticket.try_result().unwrap().is_none());
    let next = state.on_page(page(next.uid, 4, data.len() as u32, &data[split..]), now).unwrap();
    assert_eq!((next.after_id, next.offset), (4, 0));
    let reverse = br#"{"client_id":"0","changes":[{"field":"StopLoss","old":"-2","new":"-3"}]}"#;
    let next = state.on_page(page(next.uid, 5, reverse.len() as u32, reverse), now).unwrap();
    assert_eq!((next.after_id, next.offset), (5, 0));
    assert!(state.on_page(end(next.uid), now).is_none());
    let result = ticket.try_result().unwrap().unwrap();
    assert_eq!(result.since.unix_millis(), 50);
    assert!(result.from < result.since);
    assert_eq!(result.strategy_id, request(0).strategy_id);
    assert_eq!(result.edits.len(), 2);
    assert_eq!(result.edits[0].client_id, u64::MAX);
    assert_eq!(result.edits[0].changes[0].new, value);
    assert_eq!(result.edits[0].at, result.edits[1].at);
    assert_eq!(result.edits[1].changes[0].new, "-3");
    assert!(state.pending.is_empty());
}

#[test]
fn unrelated_and_duplicate_pages_do_not_keep_a_request_alive() {
    let now = Instant::now();
    let mut state = StrategyHistoryRequests::default();
    let ticket = begin(&mut state, 1, now);
    assert!(state.on_page(end(2), now + PAGE_TIMEOUT).is_none());
    state.tick(now + PAGE_TIMEOUT);
    assert_eq!(ticket.try_result(), Err(StrategyHistoryError::Unavailable));
    assert!(state.pending.is_empty());
}

#[test]
fn progress_renews_each_page_wait_without_a_whole_query_deadline() {
    let now = Instant::now();
    let mut state = StrategyHistoryRequests::default();
    let ticket = begin(&mut state, 1, now);
    let data = br#"{"client_id":"42","changes":[]}"#;
    let next = state.on_page(page(1, 1, data.len() as u32, &data[..5]), now + PAGE_TIMEOUT / 2).unwrap();
    state.tick(now + PAGE_TIMEOUT);
    assert!(ticket.try_result().unwrap().is_none());
    let next = state.on_page(page(next.uid, 1, data.len() as u32, &data[5..]), now + PAGE_TIMEOUT).unwrap();
    state.on_page(end(next.uid), now + PAGE_TIMEOUT * 2 - Duration::from_secs(1));
    assert_eq!(ticket.try_result().unwrap().unwrap().edits.len(), 1);
}

#[test]
fn restart_and_other_clients_do_not_mix_results() {
    let now = Instant::now();
    let mut first = StrategyHistoryRequests::default();
    let mut second = StrategyHistoryRequests::default();
    let old = begin(&mut first, 1, now);
    let other = begin(&mut second, 1, now);
    first.interrupt();
    assert_eq!(old.try_result(), Err(StrategyHistoryError::Interrupted));
    assert!(first.on_page(end(1), now).is_none());
    assert!(other.try_result().unwrap().is_none());
    second.on_page(end(1), now);
    assert!(other.try_result().unwrap().unwrap().edits.is_empty());
}

#[test]
fn malformed_or_changed_partial_page_never_becomes_an_empty_success() {
    let now = Instant::now();
    for second in [page(2, 8, 5, b"abc"), end(2), page(2, 7, 6, b"abc"), page(2, 7, 5, b"abcd")] {
        let mut state = StrategyHistoryRequests::default();
        let ticket = begin(&mut state, 1, now);
        let next = state.on_page(page(1, 7, 5, b"ab"), now).unwrap();
        state.on_page(HistoryPage { uid: next.uid, ..second }, now);
        assert_eq!(ticket.try_result(), Err(StrategyHistoryError::InvalidResponse));
        assert!(state.pending.is_empty());
    }
}

#[test]
fn core_error_and_json_error_are_reported_and_release_partial_state() {
    let now = Instant::now();
    let mut state = StrategyHistoryRequests::default();
    let ticket = begin(&mut state, 1, now);
    state.on_page(HistoryPage { status: 2, data: b"archive unavailable".to_vec(), ..end(1) }, now);
    assert_eq!(ticket.try_result(), Err(StrategyHistoryError::Core("archive unavailable".into())));
    let ticket = begin(&mut state, 2, now);
    state.on_page(page(2, 1, 1, b"{"), now);
    assert_eq!(ticket.try_result(), Err(StrategyHistoryError::InvalidResponse));
}

#[test]
fn response_codec_rejects_truncated_metadata() {
    for len in 0..29 { assert!(HistoryPage::parse(1, &vec![0; len]).is_none()); }
    let p = HistoryPage::parse(1, &[0; 29]).unwrap();
    assert_eq!(p.uid, 1);
    assert_eq!(p.status, 0);
}

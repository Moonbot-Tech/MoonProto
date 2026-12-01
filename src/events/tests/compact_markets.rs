use super::*;

fn response(data: Vec<u8>) -> EngineResponse {
    EngineResponse {
        ver: CURRENT_PROTO_CMD_VER, request_uid: 42, method: EngineMethod::ExpandCompactMarkets,
        success: true, error_code: 0, error_msg: String::new(), data,
    }
}

#[test]
fn compact_expansion_reports_added_count_and_refreshes_without_trade_subscriptions() {
    for count in [0i32, 1, 400] {
        let mut d = EventDispatcher::new();
        seed_event_markets(&mut d, &["BTCUSDT"]);
        d.queue_engine_action_response(EngineActionKind::ExpandCompactMarkets, response(count.to_le_bytes().to_vec()));
        assert!(matches!(&d.take_queued_events()[..], [Event::EngineAction(e)]
            if e.success && e.added_markets == Some(count as u32) && e.request_uid == Some(42)));
        // Completion does not invent market records: fetch the authoritative catalogue.
        assert_eq!(d.markets.markets.len(), 1);
        let client = crate::client::Client::new(dummy_client_cfg());
        let mut out = Vec::new();
        let mut actions = Vec::new();
        dispatch_active_packet_for_test(&mut d, Command::API, &[], 1_000, &mut out, &client, &mut actions);
        assert_eq!(actions.iter().filter(|a| matches!(a, ActiveAction::RequestMarketsList)).count(), 1);
        actions.clear();
        dispatch_active_packet_for_test(&mut d, Command::API, &[], 1_001, &mut out, &client, &mut actions);
        assert!(!actions.iter().any(|a| matches!(a, ActiveAction::RequestMarketsList)));
    }
}

#[test]
fn compact_expansion_rejects_invalid_counts_and_keeps_core_errors() {
    let mut wrong = response(1i32.to_le_bytes().to_vec());
    wrong.method = EngineMethod::GetMarketsList;
    let mut failed = response(Vec::new());
    failed.success = false;
    failed.error_code = 503;
    failed.error_msg = "Market refresh busy or stopped".into();
    for resp in [response(vec![]), response(vec![1, 0, 0]), response(vec![0; 5]),
        response((-1i32).to_le_bytes().to_vec()), wrong, failed.clone()]
    {
        let mut d = EventDispatcher::new();
        d.queue_engine_action_response(EngineActionKind::ExpandCompactMarkets, resp);
        assert!(d.force_markets_list_refresh); // Repair even a partial exchange refresh.
        let events = d.take_queued_events();
        let [Event::EngineAction(e)] = events.as_slice() else { panic!("completion expected") };
        assert!(!e.success);
        assert_eq!(e.added_markets, None);
        if e.error_code == 503 { assert_eq!(e.error_msg, failed.error_msg); }
    }
}

#[test]
fn compact_catalogue_accepts_new_names_before_prices_or_listing_notification() {
    for (compact, initial) in [(false, false), (true, false), (true, true)] {
        let mut d = EventDispatcher::new();
        if !initial { seed_event_markets(&mut d, &["BTCUSDT"]); }
        d.kernel_health.extreme_memory_mode = Some(compact);
        let mut data = 2i32.to_le_bytes().to_vec();
        write_market(&mut data, &event_market("BTCUSDT"), 2);
        write_market(&mut data, &event_market("ETHUSDT"), 2);
        data.extend_from_slice(&0i32.to_le_bytes());
        let mut resp = response(data);
        resp.ver = 2;
        resp.method = EngineMethod::GetMarketsList;
        let mut events = Vec::new();
        assert!(d.apply_get_markets_list_response(&resp, &mut events));
        assert_eq!(d.markets.get("ETHUSDT").is_some(), compact);
        assert_eq!(d.markets.market_by_index(1).is_some(), compact);
        assert_eq!(events.iter().any(|e| matches!(e, Event::Markets(MarketsEvent::NewMarketsAdded { names })
            if names == &["ETHUSDT"])), compact && !initial);
        if initial {
            assert!(!events.iter().any(|e| matches!(e, Event::Markets(MarketsEvent::NewMarketsAdded { .. }))));
        }
    }
}

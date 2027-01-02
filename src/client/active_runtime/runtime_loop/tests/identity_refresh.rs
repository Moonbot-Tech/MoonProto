use super::*;

fn connected_identity() -> (Client, crate::events::EventDispatcher, RuntimePending) {
    let mut client = identity_client();
    let auth = crate::commands::engine_api::parse_auth_check_response(&identity_auth_response(1, 101).data).unwrap();
    client.set_auth_info(auth.clone());
    client.set_domain_ready(true);
    let mut dispatcher = crate::events::EventDispatcher::new();
    dispatcher.set_session_identity(client.server_info().clone(), Some(auth));
    dispatcher.take_queued_events();
    (client, dispatcher, RuntimePending::default())
}

fn begin_auth(client: &mut Client, dispatcher: &mut crate::events::EventDispatcher, pending: &mut RuntimePending) {
    assert!(!poll_server_info(client, pending, dispatcher));
    let uid = pending.server_info.as_ref().unwrap().request_uid;
    client.pending_api.api_pending.dispatch(identity_response(uid, true));
    assert!(!poll_server_info(client, pending, dispatcher));
    assert!(pending.server_info.as_ref().unwrap().base_info.is_some());
}

#[test]
fn binance_portfolio_margin_follows_the_authenticated_core_process() {
    let (mut client, mut dispatcher, mut pending) = connected_identity();
    for (token, mode) in [(2, Some(true)), (3, Some(false)), (4, Some(true)), (5, None)] {
        client.peer_app_token = token;
        begin_auth(&mut client, &mut dispatcher, &mut pending);
        assert!(dispatcher.snapshot().auth_info().is_none());
        let uid = pending.server_info.as_ref().unwrap().request_uid;
        let mut reply = identity_auth_response(uid, 0);
        // Captured from the core's offline Binance PM test, including a nonzero 64-bit referral.
        reply.data = vec![0; 17];
        reply.data.extend_from_slice(&[0xb0, 4, 0, 0, 0, 0, 0, 8, 7, 6, 5, 4, 3, 2, 1]);
        reply.data.extend(mode.map(u8::from));
        client.pending_api.api_pending.dispatch(reply);
        assert!(poll_server_info(&mut client, &mut pending, &mut dispatcher));
        assert_eq!(dispatcher.snapshot().auth_info().unwrap().binance_portfolio_margin, mode);
    }
}

#[test]
fn restart_resumes_early_strategy_request_with_the_new_schema() {
    use crate::commands::strat::{build_snapshot_from_strategies, build_snapshot_request, StratCommand};
    use crate::events::{ActiveDispatchContext, EventDispatcher};
    use crate::state::StratEvent;

    fn deliver(client: &Client, d: &mut EventDispatcher, packet: &[u8]) -> Vec<crate::Event> {
        let mut events = Vec::new();
        let mut actions = Vec::new();
        let ctx = ActiveDispatchContext::from_client(client);
        d.dispatch_into_active_actions(Command::Strat, packet, 0, &mut events, &ctx, &mut actions);
        client.apply_active_actions(actions);
        events
    }

    fn outgoing(client: &Client) -> Vec<StratCommand> {
        let (sliced, high, low) = client.take_send_queues_for_test();
        sliced.into_iter().chain(high).chain(low)
            .filter(|item| item.cmd == Command::Strat.to_byte())
            .map(|item| StratCommand::parse(&item.data).unwrap()).collect()
    }

    let (mut client, mut d, mut pending) = connected_identity();
    apply_strategy_test_list(&mut d, &strategy_test_list(1));
    let old = d.snapshot();
    client.peer_app_token = 2;
    assert!(!poll_server_info(&mut client, &mut pending, &mut d));
    assert!(!client.is_domain_ready());
    deliver(&client, &mut d, &build_snapshot_request(99));
    assert!(outgoing(&client).is_empty());
    begin_auth(&mut client, &mut d, &mut pending);
    assert!(outgoing(&client).is_empty());
    finish_identity_auth(&mut client, &mut pending, &mut d, 202);
    assert!(matches!(outgoing(&client).as_slice(), [StratCommand::SchemaRequest { .. }]));

    let schema = comment_strategy_schema_packet(&["Kind1", "MiniSpread"]);
    // Another client already knows the new schema. Reuse must still release the pending reply.
    let mut peer = EventDispatcher::new();
    peer.dispatch_into(Command::Strat, &schema, 0, &mut Vec::new());
    let shared = peer.strats().strategy_schema_id().unwrap();
    let events = deliver(&client, &mut d, &schema);
    assert_eq!(d.strats().strategy_schema_id(), Some(shared));
    assert_ne!(old.strats().strategy_schema_id(), Some(shared));
    assert!(events.iter().any(|e| matches!(e, crate::Event::Strat(StratEvent::SchemaApplied { kind_count: 2, .. }))));
    assert!(d.strats().strategy_schema_revision() > old.strats().strategy_schema_revision());
    let sent = outgoing(&client);
    let [StratCommand::Snapshot(reply)] = sent.as_slice() else { panic!("expected one strategy reply") };
    assert!(reply.full);
    let batch = crate::commands::strategy_serializer::parse_strategy_batch(&reply.data).unwrap();
    assert_eq!(batch.strategies.len(), 1);

    let mut rows = strategy_test_list(2);
    rows[1].kind = 2;
    let full = build_snapshot_from_strategies(100, 43, true, d.strats().strategy_schema().unwrap(), &rows);
    let events = deliver(&client, &mut d, &full);
    assert!(events.iter().any(|e| matches!(e, crate::Event::Strat(StratEvent::SnapshotFull { .. }))));
    assert_eq!(d.snapshot().strategy_snapshot(2).unwrap().kind, 2);
    assert!(old.strategy_snapshot(2).is_none());
    deliver(&client, &mut d, &schema);
    assert!(outgoing(&client).is_empty(), "the deferred request must be consumed once");
}

#[test]
fn identity_refresh_retries_auth_without_exposing_a_mixed_pair_or_hot_retry_loop() {
    let (mut client, mut dispatcher, mut pending) = connected_identity();
    let old = dispatcher.snapshot();
    client.peer_app_token = 2;
    begin_auth(&mut client, &mut dispatcher, &mut pending);
    assert!(matches!(dispatcher.take_queued_events().as_slice(), [crate::Event::IdentityUpdated]));
    assert!(!dispatcher.snapshot().identity_is_current());
    assert!(dispatcher.snapshot().auth_info().is_none());
    assert_eq!(dispatcher.snapshot().server_info().version_suffix.as_deref(), Some("R1"));
    assert!(!client.domain_ready_for_typed_send());
    client.take_send_queues_for_test();
    for malformed in [false, true] {
        let uid = pending.server_info.as_ref().unwrap().request_uid;
        let mut response = identity_auth_response(uid, 202);
        if malformed { response.data.truncate(8); } else { response.success = false; }
        client.pending_api.api_pending.dispatch(response);
        for _ in 0..3 {
            assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
            assert_eq!(pending.server_info.as_ref().unwrap().request_uid, uid);
            assert!(!client.domain_ready_for_typed_send());
        }
        assert!(dispatcher.take_queued_events().is_empty());
        assert!(client.take_send_queues_for_test().0.is_empty());
        pending.server_info.as_mut().unwrap().deadline = Instant::now();
        assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
        assert_ne!(pending.server_info.as_ref().unwrap().request_uid, uid);
        let (sliced, _, _) = client.take_send_queues_for_test();
        assert_eq!(sliced.len(), 1);
        assert_eq!(engine_request_method(&sliced[0].data), Some(EngineMethod::AuthCheck));
    }
    finish_identity_auth(&mut client, &mut pending, &mut dispatcher, 202);
    let published = RwLock::new(None);
    let events = take_queued_events_and_publish_snapshot(&client, &mut dispatcher, &published, true);
    assert!(matches!(events.as_slice(), [crate::Event::IdentityUpdated]));
    let current = published.read().clone().unwrap();
    assert!(current.identity_is_current());
    assert_eq!(current.server_info().version_suffix.as_deref(), Some("R2"));
    assert_eq!(current.auth_info().unwrap().binance_account_id, 202);
    assert_eq!(old.auth_info().unwrap().binance_account_id, 101);
    assert_eq!(old.server_info().version_suffix.as_deref(), Some("R1"));
}

#[test]
fn identity_refresh_discards_auth_from_a_process_that_changed_after_basecheck() {
    let (mut client, mut dispatcher, mut pending) = connected_identity();
    client.peer_app_token = 2;
    begin_auth(&mut client, &mut dispatcher, &mut pending);
    let old_uid = pending.server_info.as_ref().unwrap().request_uid;
    client.pending_api.api_pending.dispatch(identity_auth_response(old_uid, 202));
    client.peer_app_token = 3;
    assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
    assert!(!dispatcher.snapshot().identity_is_current());
    assert!(pending.server_info.as_ref().unwrap().base_info.is_none());
    let uid = pending.server_info.as_ref().unwrap().request_uid;
    client.pending_api.api_pending.dispatch(identity_response(uid, true));
    assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
    finish_identity_auth(&mut client, &mut pending, &mut dispatcher, 303);
    assert_eq!(dispatcher.snapshot().auth_info().unwrap().binance_account_id, 303);
    assert_eq!(client.identity.server_info_peer_app_token, 3);
}

#[test]
fn identity_refresh_rejects_partial_basecheck_without_erasing_market_state() {
    let (mut client, mut dispatcher, mut pending) = connected_identity();
    market_switch::seed_market(&mut dispatcher, "BTCUSDT");
    let retained = dispatcher.markets.get("BTCUSDT").unwrap();
    client.peer_app_token = 2;
    poll_server_info(&mut client, &mut pending, &mut dispatcher);
    let uid = pending.server_info.as_ref().unwrap().request_uid;
    let mut response = identity_response(uid, true);
    response.data.truncate(8);
    client.pending_api.api_pending.dispatch(response);
    assert!(!poll_server_info(&mut client, &mut pending, &mut dispatcher));
    assert!(pending.previous_market.is_none());
    assert_eq!(pending.server_info.as_ref().unwrap().request_uid, uid);
    assert!(dispatcher.markets.get("BTCUSDT").unwrap().ptr_eq(&retained));
}

#[test]
fn identity_refresh_preserves_a_valid_unknown_account_instead_of_reusing_the_old_id() {
    let (mut client, mut dispatcher, mut pending) = connected_identity();
    client.peer_app_token = 2;
    begin_auth(&mut client, &mut dispatcher, &mut pending);
    finish_identity_auth(&mut client, &mut pending, &mut dispatcher, 0);
    assert!(dispatcher.snapshot().identity_is_current());
    assert_eq!(dispatcher.snapshot().auth_info().unwrap().binance_account_id, 0);
    assert!(client.domain_ready_for_typed_send());
}

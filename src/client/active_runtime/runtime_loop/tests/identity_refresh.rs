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

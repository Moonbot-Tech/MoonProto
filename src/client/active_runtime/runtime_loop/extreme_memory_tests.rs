use super::*;
use crate::commands::engine_api::{EngineMethod, EngineResponse};
use crate::events::{EngineActionKind, Event, EventDispatcher};

#[test]
fn process_restart_is_one_addressed_intent_and_does_not_predict_shutdown_or_repeat() {
    let mut client = Client::new(tests::dummy_cfg());
    client.testing_set_domain_ready(true);
    let mut d = EventDispatcher::new();
    let mut pending = RuntimePending::default();
    handle_command(&mut client, &mut d, RuntimeCommand::Ui(UiRuntimeCommand::CoreRestart { uid: 42 }), &mut pending);
    let (sliced, high, low) = client.take_send_queues_for_test();
    assert!(sliced.is_empty() && low.is_empty());
    assert_eq!(high.len(), 1);
    assert!(high[0].encrypted);
    assert_eq!(high[0].cmd, Command::UI.to_byte());
    assert_eq!(&high[0].data[3..11], &42u64.to_le_bytes());
    assert_eq!(high[0].data[0], 70);
    assert_eq!(&high[0].data[11..], &[0, 0, 0]);
    assert!(d.take_queued_events().is_empty());
    assert!(pending.engine_actions.is_empty());
}

#[test]
fn compact_expansion_matches_uid_and_discards_old_core_or_expired_reply() {
    for stale in [0, 1, 2] {
        let mut client = Client::new(tests::dummy_cfg());
        client.testing_set_domain_ready(true);
        client.peer_app_token = 1;
        let mut d = EventDispatcher::new();
        let mut pending = RuntimePending::default();
        let payload = crate::commands::engine_request::expand_compact_markets();
        assert_eq!(payload[11], 41);
        assert_eq!(&payload[12..], &[0; 10]);
        let ticket = EngineActionTicket {
            kind: EngineActionKind::ExpandCompactMarkets,
            request_uid: engine_request_uid(&payload), method: EngineMethod::ExpandCompactMarkets,
        };
        handle_command(&mut client, &mut d, RuntimeCommand::EngineAction {
            kind: ticket.kind.clone(), ticket: ticket.clone(), payload,
        }, &mut pending);
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(high.is_empty() && low.is_empty() && sliced.len() == 1 && sliced[0].encrypted);
        let resp = EngineResponse {
            ver: crate::commands::registry::CURRENT_PROTO_CMD_VER, request_uid: ticket.request_uid.unwrap(),
            method: ticket.method, success: true, error_code: 0, error_msg: String::new(),
            data: 2i32.to_le_bytes().to_vec(),
        };
        assert!(client.pending_api.api_pending.dispatch(resp.clone()).is_none());
        if stale == 1 { pending.engine_actions[0].deadline = Instant::now(); }
        poll_engine_actions(&mut pending.engine_actions, &mut d, &client.pending_api.api_pending,
            if stale == 2 { 2 } else { 1 });
        assert!(pending.engine_actions.is_empty());
        assert!(matches!(&d.take_queued_events()[..], [Event::EngineAction(e)]
            if ticket.matches(e) && e.success == (stale == 0) && e.added_markets == (stale == 0).then_some(2)));
        assert!(client.pending_api.api_pending.dispatch(resp).is_some());
    }
}

#[test]
fn extreme_memory_action_is_encrypted_and_does_not_predict_running_mode() {
    for enabled in [false, true] {
        for success in [false, true] {
            let mut client = Client::new(tests::dummy_cfg());
            client.testing_set_domain_ready(true);
            let mut dispatcher = EventDispatcher::new();
            dispatcher.kernel_health.extreme_memory_mode = Some(!enabled);
            let mut pending = RuntimePending::default();
            let payload = crate::commands::engine_request::set_extreme_memory_mode(enabled);
            let ticket = EngineActionTicket {
                kind: EngineActionKind::SetExtremeMemoryMode { enabled },
                request_uid: engine_request_uid(&payload), method: EngineMethod::SetExtremeMemoryMode,
            };
            handle_command(&mut client, &mut dispatcher, RuntimeCommand::EngineAction {
                kind: ticket.kind.clone(), ticket: ticket.clone(), payload,
            }, &mut pending);
            let (sliced, high, low) = client.take_send_queues_for_test();
            assert!(high.is_empty() && low.is_empty());
            assert_eq!(sliced.len(), 1);
            assert!(sliced[0].encrypted);
            assert_eq!(sliced[0].cmd, Command::API.to_byte());
            let response = EngineResponse {
                ver: crate::commands::registry::CURRENT_PROTO_CMD_VER,
                request_uid: ticket.request_uid.unwrap(), method: ticket.method,
                success, error_code: 0,
                error_msg: if success { String::new() } else { "Cannot save settings".into() },
                data: Vec::new(),
            };
            assert!(client.pending_api.api_pending.dispatch(response.clone()).is_none());
            poll_engine_actions(&mut pending.engine_actions, &mut dispatcher, &client.pending_api.api_pending, 0);
            assert!(matches!(&dispatcher.take_queued_events()[..], [Event::EngineAction(event)]
                if ticket.matches(event) && event.success == success && event.error_msg == response.error_msg));
            assert_eq!(dispatcher.snapshot().kernel_health().extreme_memory_mode, Some(!enabled));
            assert!(pending.engine_actions.is_empty());
            assert!(client.pending_api.api_pending.dispatch(response).is_some());
        }
    }
}

#[test]
fn extreme_memory_action_timeout_does_not_resubmit_the_change() {
    let mut client = Client::new(tests::dummy_cfg());
    client.testing_set_domain_ready(true);
    let mut dispatcher = EventDispatcher::new();
    let mut pending = RuntimePending::default();
    let payload = crate::commands::engine_request::set_extreme_memory_mode(true);
    let ticket = EngineActionTicket {
        kind: EngineActionKind::SetExtremeMemoryMode { enabled: true },
        request_uid: engine_request_uid(&payload), method: EngineMethod::SetExtremeMemoryMode,
    };
    handle_command(&mut client, &mut dispatcher, RuntimeCommand::EngineAction {
        kind: ticket.kind.clone(), ticket: ticket.clone(), payload,
    }, &mut pending);
    client.take_send_queues_for_test();
    pending.engine_actions[0].deadline = Instant::now();
    poll_engine_actions(&mut pending.engine_actions, &mut dispatcher, &client.pending_api.api_pending, 1);
    assert!(pending.engine_actions.is_empty());
    assert!(matches!(&dispatcher.take_queued_events()[..], [Event::EngineAction(event)]
        if ticket.matches(event) && !event.success));
    let (sliced, high, low) = client.take_send_queues_for_test();
    assert!(sliced.is_empty() && high.is_empty() && low.is_empty());
}

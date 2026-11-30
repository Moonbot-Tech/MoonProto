use super::*;
use crate::commands::engine_api::{EngineMethod, EngineResponse};
use crate::events::{EngineActionKind, Event, EventDispatcher};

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

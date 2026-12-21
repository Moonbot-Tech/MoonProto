use super::*;
use crate::commands::engine_api::EngineResponse;
use crate::{BacktestError, BacktestId, BacktestInput, BacktestState};

fn backtest_client() -> Client {
    let mut client = ready_client();
    client.identity.capabilities = crate::commands::backtest::CAPABILITY;
    client
}

fn response(uid: u64, data: &[u8]) -> EngineResponse {
    EngineResponse {
        ver: 4, request_uid: uid, method: EngineMethod::Backtest,
        success: true, error_code: 0, error_msg: String::new(), data: data.to_vec(),
    }
}

/// Deliver encoded response bytes through the ordinary Engine API receive path.
fn receive(client: &mut Client, uid: u64, data: &[u8]) {
    let mut wire = vec![1, 4, 0];
    wire.extend_from_slice(&[0; 8]);
    wire.extend_from_slice(&uid.to_le_bytes());
    // Method, success, error code, empty message, uncompressed body.
    wire.extend_from_slice(&[44, 1, 0, 0, 0, 0, 0, 0, 0]);
    wire.extend_from_slice(&(data.len() as i32).to_le_bytes());
    wire.extend_from_slice(data);
    let mut payload = DecodedPayload::from(wire);
    let cmd = Command::API.to_byte();
    assert!(Client::dispatch_api_pending_decoded(&client.pending_api.api_pending, cmd, &mut payload));
    let mut ordinary = Vec::new();
    client.client_new_data_decoded(cmd, payload, true, false, &mut ordinary);
    assert!(ordinary.is_empty(), "the ticket is the only owner of a backtest response");
}

#[test]
fn backtest_requests_use_encrypted_wide_and_answers_match_by_uid() {
    let mut client = backtest_client();
    let mut dispatcher = crate::events::EventDispatcher::new();
    let mut pending = RuntimePending::default();
    let (tx, rx) = runtime_channel();
    let backtest = MoonBacktest { tx };
    let id = BacktestId::random();
    let mut start = backtest.start(id, BacktestInput::Report(10), &[42]).unwrap();
    let mut state = backtest.get(id).unwrap();
    drain_commands(&mut client, &mut dispatcher, &rx, &mut pending);
    let (queued, high, low) = client.take_send_queues_for_test();
    assert!(high.is_empty() && low.is_empty());
    assert_eq!(queued.len(), 2);
    for item in &queued {
        assert_eq!((item.cmd, item.data[0]), (Command::API.to_byte(), 7));
        assert_eq!(item.priority, SendPriority::Wide);
        assert!(item.encrypted);
        assert_eq!(item.data[24..40], id.to_bytes());
    }

    let body = [0, 0x88, 0x13]; // Running, 50%.
    receive(&mut client, engine_request_uid(&queued[1].data).unwrap(), &body);
    let state = state.try_result().unwrap().unwrap();
    assert_eq!(state, BacktestState::Running(5000));
    assert_eq!(start.try_result(), Ok(None));

    receive(&mut client, engine_request_uid(&queued[0].data).unwrap(), &[]);
    assert_eq!(start.try_result(), Ok(Some(())));
    assert!(dispatcher.take_queued_events().is_empty());
}

#[test]
fn unsupported_core_receives_no_backtest_request() {
    let mut client = ready_client();
    let mut pending = RuntimePending::default();
    let (tx, rx) = runtime_channel();
    let mut ticket = MoonBacktest { tx }.stop(BacktestId::random()).unwrap();
    drain_commands(&mut client, &mut crate::events::EventDispatcher::new(), &rx, &mut pending);
    assert_eq!(ticket.try_result(), Err(BacktestError::Unsupported));
    let (queued, high, low) = client.take_send_queues_for_test();
    assert!(queued.is_empty() && high.is_empty() && low.is_empty());
}

#[test]
fn rejected_request_returns_the_reason() {
    let mut client = backtest_client();
    let (tx, rx) = runtime_channel();
    let mut ticket = MoonBacktest { tx }.get(BacktestId::random()).unwrap();
    drain_commands(&mut client, &mut crate::events::EventDispatcher::new(), &rx, &mut RuntimePending::default());
    let (queued, _, _) = client.take_send_queues_for_test();
    let uid = engine_request_uid(&queued[0].data).unwrap();
    let mut answer = response(uid, &[]);
    answer.success = false;
    answer.error_code = 404;
    answer.error_msg = "expired".into();
    client.pending_api.api_pending.dispatch(answer);
    assert_eq!(ticket.try_result(), Err(BacktestError::Core { code: 404, message: "expired".into() }));
}

#[test]
fn backtest_request_queued_for_a_previous_market_is_interrupted() {
    let (tx, rx) = runtime_channel();
    let mut ticket = MoonBacktest { tx }.get(BacktestId::random()).unwrap();
    rx.discard_previous_market();
    assert!(rx.try_recv().is_err());
    assert_eq!(ticket.try_result(), Err(BacktestError::Interrupted));
}

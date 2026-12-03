use super::*;
use crate::commands::strat_history::HistoryRequest;

fn receive_history(client: &Client, dispatcher: &mut crate::events::EventDispatcher, uid: u64, end: bool) {
    let body = br#"{"client_id":"42","changes":[{"field":"StopLoss","old":"-3","new":"-2"}]}"#;
    let mut raw = vec![12, 4, 0];
    raw.extend_from_slice(&uid.to_le_bytes());
    raw.push(u8::from(!end));
    raw.extend_from_slice(&100i64.to_le_bytes());
    raw.extend_from_slice(&(if end { 0i64 } else { 7 }).to_le_bytes());
    raw.extend_from_slice(&(if end { 0i64 } else { 150 }).to_le_bytes());
    raw.extend_from_slice(&(if end { 0 } else { body.len() as u32 }).to_le_bytes());
    if !end { raw.extend_from_slice(body); }
    let mut actions = Vec::new();
    dispatcher.dispatch_into_active_actions(Command::Strat, &raw, 1_000, &mut Vec::new(),
        &crate::events::ActiveDispatchContext::from_client(client), &mut actions);
    client.apply_active_actions(actions);
}

#[test]
fn history_runs_through_runtime_encrypted_requests_and_active_pagination() {
    let mut client = ready_client();
    client.testing_set_server_token(12);
    let mut dispatcher = crate::events::EventDispatcher::new();
    dispatcher.strats.upsert(99, 1, "Retain live strategy");
    let request = HistoryRequest { uid: 30, strategy_id: u64::MAX, from_ms: 0, until_ms: 200, after_id: 0, offset: 0 };
    let (reply, rx) = mpsc::channel();
    handle_command(&mut client, &mut dispatcher, RuntimeCommand::StrategyHistory { request, reply }, &mut RuntimePending::default());
    let (sliced, high, low) = client.take_send_queues_for_test();
    assert!(sliced.is_empty() && low.is_empty());
    assert_eq!(high.len(), 1);
    assert_eq!(high[0].data, request.encode());
    assert!(high[0].encrypted);
    receive_history(&client, &mut dispatcher, 30, false);
    let (_, next, _) = client.take_send_queues_for_test();
    assert_eq!(next.len(), 1);
    assert_eq!(&next[0].data[35..43], &7i64.to_le_bytes());
    let uid = u64::from_le_bytes(next[0].data[3..11].try_into().unwrap());
    assert_ne!(uid, 30);
    assert!(rx.try_recv().is_err());
    receive_history(&client, &mut dispatcher, uid, true);
    let history = rx.try_recv().unwrap().unwrap();
    assert_eq!(history.edits[0].changes[0].new, "-2");
    assert!(dispatcher.strats.get(99).is_some());
    assert!(client.take_send_queues_for_test().1.is_empty());
}

#[test]
fn stop_change_is_rechecked_after_queueing_and_never_deferred_until_ready() {
    let mut client = ready_client();
    let mut dispatcher = crate::events::EventDispatcher::new();
    seed_runtime_order(&mut dispatcher, 7, OrderWorkerStatus::SellSet, 1);
    let (reply, rx) = mpsc::channel();
    seed_runtime_order(&mut dispatcher, 7, OrderWorkerStatus::SellDone, 2);
    handle_command(&mut client, &mut dispatcher, RuntimeCommand::StopLoss { uid: 7, price: 95.0, reply },
        &mut RuntimePending::default());
    assert!(matches!(rx.try_recv().unwrap().outcome, crate::StopLossOutcome::Rejected(_)));
    assert!(client.take_send_queues_for_test().1.is_empty());

    let (tx, commands) = mpsc::channel();
    let (reply, rx) = mpsc::channel();
    tx.send(RuntimeCommand::StopLoss { uid: 7, price: 95.0, reply }).unwrap();
    let mut deferred = VecDeque::new();
    drain_commands_during_startup(&commands, &mut deferred);
    assert!(deferred.is_empty());
    assert!(matches!(rx.try_recv().unwrap().outcome, crate::StopLossOutcome::Rejected(_)));
}

#[test]
fn stop_dispatch_does_not_confirm_itself_and_token_change_interrupts_the_receipt() {
    let mut client = ready_client();
    client.testing_set_server_token(12);
    let mut dispatcher = crate::events::EventDispatcher::new();
    receive_history(&client, &mut dispatcher, 999, true); // Establish dispatch session identity.
    seed_runtime_order(&mut dispatcher, 7, OrderWorkerStatus::SellSet, 1);
    let (reply, rx) = mpsc::channel();
    assert!(handle_command(&mut client, &mut dispatcher, RuntimeCommand::StopLoss { uid: 7, price: 95.0, reply },
        &mut RuntimePending::default()));
    let (sliced, high, low) = client.take_send_queues_for_test();
    assert!(sliced.is_empty() && low.is_empty());
    assert_eq!(high.len(), 1);
    assert!(high[0].encrypted);
    assert!(matches!(TradeCommand::parse(&high[0].data), Some(TradeCommand::OrderCommand(command))
        if matches!(command.payload, crate::commands::trade::OrderCommandPayload::Stops { order_id: 7, stops }
            if stops.stop_loss_enabled() && stops.stop_loss_fixed() && stops.stop_loss_level() == 95.0)));
    assert!(rx.try_recv().is_err());
    client.testing_set_server_token(13);
    receive_history(&client, &mut dispatcher, 999, true);
    assert!(matches!(rx.try_recv().unwrap().outcome, crate::StopLossOutcome::Unknown(_)));
    assert!(client.take_send_queues_for_test().1.is_empty());
}

#[test]
fn runtime_shutdown_preserves_the_stop_operation_details() {
    let client = ready_client();
    let mut dispatcher = crate::events::EventDispatcher::new();
    seed_runtime_order(&mut dispatcher, 7, OrderWorkerStatus::SellSet, 1);
    let (reply, rx) = mpsc::channel();
    assert!(dispatcher.orders.begin_stop_loss(7, 95.0, reply, Instant::now()).is_some());
    let (commands, inbox) = mpsc::channel();
    commands.send(RuntimeCommand::Stop).unwrap();
    let (sink, _) = MoonEventSink::queue();
    runtime_loop(client, dispatcher, &inbox, sink, Arc::new(RwLock::new(None)),
        Arc::new(RwLock::new(StartupStatus::default())), ConnectConfig::default(), None, &mut VecDeque::new());
    let result = rx.try_recv().unwrap();
    assert_eq!(result.order_uid, 7);
    assert!(result.previous.is_some());
    assert_eq!(result.requested_price, 95.0);
    assert!(matches!(result.outcome, crate::StopLossOutcome::Unknown(_)));
}

use super::*;

fn apply(orders: &mut OrderState, rev: u64, status: OrderWorkerStatus, stops: StopSettings, mask: u16) {
    let mut state = CanonicalOrderState::default();
    state.0[0] = status.to_byte();
    let mut bytes = Vec::new();
    stops.write_to(&mut bytes);
    state.section_mut(OSEC_STOPS).copy_from_slice(&bytes);
    let desc = OrderDescription::for_test("BTCUSDT", false, false);
    let hash = state_hash(rev, &desc, &state);
    orders.merge_state(10, rev, hash, mask, state, if rev == 1 { Some(desc) } else { None },
        &|_| true, 0, &mut |_| {}, &mut Vec::new());
}

fn fixture() -> (OrderState, StopSettings) {
    let mut orders = OrderState::new();
    let stops = StopSettings::disabled().with_stop_loss_fixed(98.0, 0.15)
        .with_trailing_percent(0.8, 0.2).with_take_profit_price(110.0);
    apply(&mut orders, 1, OrderWorkerStatus::SellSet, stops, ORDER_SECTION_ALL_MASK);
    (orders, stops)
}

fn begin(orders: &mut OrderState, price: f64, now: Instant) -> (Option<(u64, OrderCommandPayload)>, StopLossTicket) {
    let (reply, rx) = mpsc::channel();
    let payload = orders.begin_stop_loss(10, price, reply, now);
    (payload, StopLossTicket { order_uid: 10, reply: rx })
}


#[test]
fn delayed_matching_state_cannot_acknowledge_a_lost_stop_action() {
    let (mut orders, previous) = fixture();
    let (request, ticket) = begin(&mut orders, 95.0, Instant::now());
    let (action_id, OrderCommandPayload::StopLoss { order_id: 10, price: 95.0 }) = request.unwrap() else { panic!() };
    // These are delayed broadcasts from changes made before our command existed.
    apply(&mut orders, 2, OrderWorkerStatus::SellSet, previous.with_stop_loss_fixed(95.0, 0.15), 1 << OSEC_STOPS);
    apply(&mut orders, 3, OrderWorkerStatus::SellSet, previous, 1 << OSEC_STOPS);
    assert!(ticket.try_result().unwrap().is_none());
    orders.complete_stop_loss(action_id + 1, 10, Some(previous));
    orders.complete_stop_loss(action_id, 11, Some(previous));
    assert!(ticket.try_result().unwrap().is_none());
    // The core reports the actual previous settings, even if our cached settings differed.
    let actual_previous = previous.with_trailing_percent(1.5, 0.0);
    orders.complete_stop_loss(action_id, 10, Some(actual_previous));
    let result = ticket.try_result().unwrap().unwrap();
    assert_eq!(result.previous, Some(actual_previous));
    assert_eq!(result.outcome, StopLossOutcome::Applied);
    assert_eq!(result.requested_price, 95.0);
}

#[test]
fn equal_cached_price_is_sent_and_only_the_matching_core_receipt_reports_unchanged() {
    let (mut orders, previous) = fixture();
    let (request, ticket) = begin(&mut orders, previous.sl_level, Instant::now());
    let (action_id, _) = request.unwrap();
    assert!(ticket.try_result().unwrap().is_none());
    orders.complete_stop_loss(action_id, 10, Some(previous));
    assert_eq!(ticket.try_result().unwrap().unwrap().outcome, StopLossOutcome::Unchanged);
}

#[test]
fn closed_pending_or_invalid_order_is_not_sent() {
    for status in [OrderWorkerStatus::None, OrderWorkerStatus::BuySet, OrderWorkerStatus::SellDone] {
        let (mut orders, stops) = fixture();
        apply(&mut orders, 2, status, stops, 1 << OSEC_PHASE);
        let (payload, ticket) = begin(&mut orders, 95.0, Instant::now());
        assert!(payload.is_none());
        assert!(matches!(ticket.try_result().unwrap().unwrap().outcome, StopLossOutcome::Rejected(_)));
    }
    for price in [f64::NAN, f64::INFINITY, 0.0, -1.0] {
        let (mut orders, _) = fixture();
        let (payload, ticket) = begin(&mut orders, price, Instant::now());
        assert!(payload.is_none());
        assert!(matches!(ticket.try_result().unwrap().unwrap().outcome, StopLossOutcome::Rejected(_)));
    }
    let (mut orders, stops) = fixture();
    apply(&mut orders, 2, OrderWorkerStatus::BuyDone, stops, 1 << OSEC_PHASE);
    assert!(begin(&mut orders, 95.0, Instant::now()).0.is_some());
}

#[test]
fn timeout_disconnect_supersession_and_core_refusal_are_distinct() {
    let (mut orders, previous) = fixture();
    let now = Instant::now();
    let (_, timeout) = begin(&mut orders, 95.0, now);
    orders.tick_stop_losses(now + CONFIRM_TIMEOUT);
    assert!(matches!(timeout.try_result().unwrap().unwrap().outcome, StopLossOutcome::Unknown(_)));
    let (old_request, disconnected) = begin(&mut orders, 94.0, now);
    orders.interrupt_stop_losses();
    assert!(matches!(disconnected.try_result().unwrap().unwrap().outcome, StopLossOutcome::Unknown(_)));
    let (_, superseded) = begin(&mut orders, 93.0, now);
    let (new_request, refused) = begin(&mut orders, 92.0, now);
    assert!(matches!(superseded.try_result().unwrap().unwrap().outcome, StopLossOutcome::Unknown(_)));
    orders.complete_stop_loss(old_request.unwrap().0, 10, Some(previous));
    assert!(refused.try_result().unwrap().is_none());
    orders.complete_stop_loss(new_request.unwrap().0, 10, None);
    let result = refused.try_result().unwrap().unwrap();
    assert!(matches!(result.outcome, StopLossOutcome::Rejected(_)));
    assert_eq!(result.previous, None);
    assert!(orders.stop_loss_requests.is_empty());
}

#[test]
fn another_client_cannot_complete_this_clients_ticket() {
    let (mut first, previous) = fixture();
    let (mut second, _) = fixture();
    let (request, ticket) = begin(&mut first, 95.0, Instant::now());
    second.complete_stop_loss(request.unwrap().0, 10, Some(previous));
    assert!(ticket.try_result().unwrap().is_none());
    first.apply_gone(10, &mut |_| {});
    assert!(matches!(ticket.try_result().unwrap().unwrap().outcome, StopLossOutcome::Unknown(_)));
}

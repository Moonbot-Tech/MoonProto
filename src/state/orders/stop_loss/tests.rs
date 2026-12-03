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

fn begin(orders: &mut OrderState, price: f64, now: Instant) -> (Option<OrderCommandPayload>, StopLossTicket) {
    let (reply, rx) = mpsc::channel();
    let payload = orders.begin_stop_loss(10, price, reply, now);
    (payload, StopLossTicket { order_uid: 10, reply: rx })
}

#[test]
fn preserves_other_settings_and_ignores_optimistic_unrelated_or_old_updates() {
    let (mut orders, previous) = fixture();
    let (payload, ticket) = begin(&mut orders, 95.0, Instant::now());
    let Some(OrderCommandPayload::Stops { order_id: 10, stops: requested }) = payload else { panic!() };
    assert_eq!(requested, previous.with_stop_loss_fixed(95.0, previous.sl_spread));
    assert_eq!(orders.get(10).unwrap().stops, requested); // Optimistic UI is not confirmation.
    assert!(ticket.try_result().unwrap().is_none());
    apply(&mut orders, 1, OrderWorkerStatus::SellSet, requested, 1 << OSEC_STOPS);
    assert!(ticket.try_result().unwrap().is_none());
    apply(&mut orders, 2, OrderWorkerStatus::SellSet, requested, 1 << OSEC_FLAGS);
    assert!(ticket.try_result().unwrap().is_none());
    // A matching price without fixed mode or with a disabled SL does not confirm the request.
    apply(&mut orders, 3, OrderWorkerStatus::SellSet, previous.with_stop_loss_percent(95.0, 0.15), 1 << OSEC_STOPS);
    assert!(ticket.try_result().unwrap().is_none());
    let mut disabled = requested;
    disabled.stop_loss_on = DelphiBool::FALSE;
    apply(&mut orders, 4, OrderWorkerStatus::SellSet, disabled, 1 << OSEC_STOPS);
    assert!(ticket.try_result().unwrap().is_none());
    apply(&mut orders, 5, OrderWorkerStatus::SellSet, requested, 1 << OSEC_STOPS);
    let result = ticket.try_result().unwrap().unwrap();
    assert_eq!(result.previous, Some(previous));
    assert_eq!(result.requested_price, 95.0);
    assert_eq!(result.outcome, StopLossOutcome::Applied);
    assert!(orders.stop_loss_requests.is_empty());
}

#[test]
fn a_filled_entry_is_an_open_position_before_the_exit_is_placed() {
    let mut orders = OrderState::new();
    apply(&mut orders, 1, OrderWorkerStatus::BuyDone, StopSettings::disabled(), ORDER_SECTION_ALL_MASK);
    let (payload, ticket) = begin(&mut orders, 95.0, Instant::now());
    assert!(payload.is_some());
    assert!(ticket.try_result().unwrap().is_none());
    apply(&mut orders, 2, OrderWorkerStatus::SellSet,
        StopSettings::disabled().with_stop_loss_fixed(95.0, 0.0), ORDER_SECTION_ALL_MASK);
    assert_eq!(ticket.try_result().unwrap().unwrap().outcome, StopLossOutcome::Applied);
}

#[test]
fn closed_pending_or_invalid_order_is_not_sent() {
    let now = Instant::now();
    for status in [OrderWorkerStatus::None, OrderWorkerStatus::BuySet, OrderWorkerStatus::SellDone] {
        let (mut orders, stops) = fixture();
        apply(&mut orders, 2, status, stops, 1 << OSEC_PHASE);
        let (payload, ticket) = begin(&mut orders, 95.0, now);
        assert!(payload.is_none());
        assert!(matches!(ticket.try_result().unwrap().unwrap().outcome, StopLossOutcome::Rejected(_)));
    }
    for price in [f64::NAN, f64::INFINITY, 0.0, -1.0] {
        let (mut orders, _) = fixture();
        let (payload, ticket) = begin(&mut orders, price, now);
        assert!(payload.is_none());
        assert!(matches!(ticket.try_result().unwrap().unwrap().outcome, StopLossOutcome::Rejected(_)));
    }
}

#[test]
fn timeout_and_disconnect_are_unknown_without_automatic_resend() {
    let (mut orders, _) = fixture();
    let now = Instant::now();
    let (_, ticket) = begin(&mut orders, 95.0, now);
    orders.tick_stop_losses(now + CONFIRM_TIMEOUT);
    assert!(matches!(ticket.try_result().unwrap().unwrap().outcome, StopLossOutcome::Unknown(_)));
    assert!(orders.stop_loss_requests.is_empty());
    let (_, ticket) = begin(&mut orders, 94.0, now);
    orders.interrupt_stop_losses();
    assert!(matches!(ticket.try_result().unwrap().unwrap().outcome, StopLossOutcome::Unknown(_)));
}

#[test]
fn superseding_with_original_price_still_sends_and_noop_legacy_update_does_not_cancel_wait() {
    let (mut orders, previous) = fixture();
    let now = Instant::now();
    let (payload, same) = begin(&mut orders, previous.sl_level, now);
    assert!(payload.is_none());
    assert_eq!(same.try_result().unwrap().unwrap().outcome, StopLossOutcome::Unchanged);
    let (_, first) = begin(&mut orders, 95.0, now);
    let same = orders.get(10).unwrap().stops;
    assert!(orders.send_stops_if_changed(10, &same).is_none());
    assert!(first.try_result().unwrap().is_none());
    let (payload, second) = begin(&mut orders, previous.sl_level, now);
    assert!(payload.is_some());
    assert!(matches!(first.try_result().unwrap().unwrap().outcome, StopLossOutcome::Unknown(_)));
    assert!(second.try_result().unwrap().is_none());
    apply(&mut orders, 2, OrderWorkerStatus::SellSet, previous, 1 << OSEC_STOPS);
    assert_eq!(second.try_result().unwrap().unwrap().outcome, StopLossOutcome::Applied);
}

#[test]
fn another_order_or_client_cannot_confirm_this_request() {
    let (mut first, previous) = fixture();
    let (mut second, _) = fixture();
    let (_, ticket) = begin(&mut first, 95.0, Instant::now());
    apply(&mut second, 2, OrderWorkerStatus::SellSet, previous.with_stop_loss_fixed(95.0, 0.15), 1 << OSEC_STOPS);
    assert!(ticket.try_result().unwrap().is_none());
    first.observe_stop_loss(11, 1 << OSEC_STOPS);
    assert!(ticket.try_result().unwrap().is_none());
    first.apply_gone(10, &mut |_| {});
    assert!(matches!(ticket.try_result().unwrap().unwrap().outcome, StopLossOutcome::Unknown(_)));
}

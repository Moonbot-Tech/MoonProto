use super::*;

pub(super) fn check_stop_loss(cfg: &FireConfig, a: &mut Session, b: &mut Session, order: &moonproto::state::Order) {
    let price = order.buy_order.mean_price * if order.is_short { 1.5 } else { 0.5 };
    let expected = order.stops.with_stop_loss_fixed(price, order.stops.stop_loss_spread());
    let ticket = a.client.orders().set_stop_loss(order.uid, price).expect("set selected position stop");
    let mut result = None;
    assert!(pump_pair_until_sessions(a, b, cfg.wait, "core-confirmed stop-loss change", |_, _| {
        if result.is_none() { result = ticket.try_result().expect("stop runtime must stay alive"); }
        result.is_some()
    }));
    let result = result.unwrap();
    assert_eq!(result.order_uid, order.uid);
    assert_eq!(result.previous, Some(order.stops));
    assert_eq!(result.outcome, moonproto::StopLossOutcome::Applied);
    assert!(pump_pair_until_sessions(a, b, cfg.wait, "only SL changed on both clients", |a, b| {
        [a, b].iter().all(|session| session.state_snapshot().orders().get(order.uid)
            .is_some_and(|current| current.stops == expected))
    }));
    a.client.orders().update_stops(order.uid, order.stops).expect("restore fixture stops");
    assert!(pump_pair_until_sessions(a, b, cfg.wait, "fixture stop settings restored", |a, b| {
        [a, b].iter().all(|session| session.state_snapshot().orders().get(order.uid)
            .is_some_and(|current| current.stops == order.stops))
    }));
}

pub(super) fn check_saved_edits(
    cfg: &FireConfig, a: &mut Session, b: &mut Session, strategy_id: u64, since_ms: u64,
    field: &str, values: [&str; 2],
) {
    let [original, changed] = values;
    let ticket = a.client.strategies().request_history(
        strategy_id, MoonTime::from_unix_millis((since_ms as i64 - 60_000).max(0)),
        MoonTime::from_unix_millis(now_epoch_ms() as i64 + 60_000),
    ).expect("request persisted strategy edits");
    let mut result = None;
    assert!(pump_pair_until_sessions(a, b, cfg.wait.max(Duration::from_secs(20)), "core strategy-edit history", |_, _| {
        result = match ticket.try_result() {
            Ok(None) => None,
            Ok(Some(history)) => Some(Ok(history)),
            Err(error) => Some(Err(error)),
        };
        result.is_some()
    }));
    // Explicit compatibility run only; normal full FireTest requires the new core history.
    if std::env::var("MOONPROTO_FIRETEST_EXPECT_HISTORY_UNAVAILABLE").as_deref() == Ok("1") {
        assert_eq!(result.unwrap(), Err(moonproto::StrategyHistoryError::Unavailable));
        println!("OK: compatibility core reports history unavailable, not an empty history");
        return;
    }
    let history = result.unwrap().expect("core must provide saved history");
    // A truncated coverage boundary still sorts before today, even on an empty page.
    assert!(history.since.unix_millis() > i64::from(u32::MAX) && history.since <= MoonTime::now(),
        "invalid strategy history coverage: {:?}", history.since);
    for edit in &history.edits {
        assert!(edit.at >= history.since && edit.at >= history.from && edit.at < history.until,
            "edit {} outside the archive or requested UTC window: {:?}", edit.id, edit.at);
    }
    let outward = history.edits.iter().position(|edit| edit.client_id != 0 && edit.changes.iter()
        .any(|change| change.field == field && change.old == original && change.new == changed))
        .expect("archive must contain the actual outbound edit");
    assert!(history.edits.iter().skip(outward + 1).any(|edit| edit.client_id != 0 && edit.changes.iter()
        .any(|change| change.field == field && change.old == changed && change.new == original)),
        "archive must preserve the reverse edit, not just the final value");
    println!("OK: core history retains both directions for strategy={strategy_id} field={field} since_ms={} at_ms={}",
        history.since.unix_millis(), history.edits[outward].at.unix_millis());
}

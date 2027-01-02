use super::*;
use crate::trade_feed::FeedScope;
use crate::{TradeFeedConfig, TradeRow, TradeRowKinds as K};

fn setup() -> EventDispatcher {
    let mut d = EventDispatcher::new();
    seed_event_markets(&mut d, &["BTCUSDT", "ETHUSDT"]);
    d.markets.apply_markets_indexes(vec!["BTCUSDT".into(), "ETHUSDT".into()]);
    d
}

fn set(d: &mut EventDispatcher, plan: &FeedScope) {
    d.set_trade_storage_intent(Some(&crate::client::TradeStorageIntent {
        scope: Arc::new(TradeStorageScope::Feed(plan.clone())), retain_mm_orders: plan.wants_mm(),
    }), 45000.0);
}

fn live(d: &mut EventDispatcher, packet: &[u8]) {
    assert!(d.client_new_data_trades_stream(packet, 1000, Some(45000.0), Some(0), &mut vec![]));
}

#[test]
fn recording_alone_routes_every_matching_row_without_a_store_or_tail_update() {
    let mut d = setup();
    let (plan, reader) = FeedScope::new(TradeFeedConfig::new(K::TRADES | K::LIQUIDATIONS, 4.try_into().unwrap())
        .for_markets(["ETHUSDT"]));
    set(&mut d, &plan);
    let mut p = trades_payload_with_market_sections(1, &[0, 1, 99]);
    p.pop();
    push_trades_section(&mut p, 2, 1, &[(1, 9., 1.)]);
    push_liquidation_section(&mut p, 1, &[(2, 102., -1.), (3, 103., -2.)]);
    p.push(0);
    live(&mut d, &p);
    assert!(d.market_history.is_none());
    assert_eq!(d.markets.market_by_index(1).unwrap().trade_state(), Default::default());
    d.markets.apply_markets_indexes(vec!["ETHUSDT".into(), "BTCUSDT".into()]);
    let batch = reader.try_recv().unwrap();
    let sections: Vec<_> = batch.sections().collect();
    assert_eq!(sections.len(), 2);
    assert!(sections.iter().all(|s| s.market() == "ETHUSDT"));
    assert_eq!(sections[0].kind(), K::TRADES);
    assert_eq!(sections[1].kind(), K::LIQUIDATIONS);
    assert_eq!(sections[1].rows().len(), 2);
    assert!(matches!(sections[1].rows().last().unwrap(), TradeRow::Trade(t) if t.qty == -2.));
    live(&mut d, &trades_payload_with_market_sections(2, &[1]));
    assert!(reader.try_recv().is_none());
}

#[test]
fn shared_chart_and_recording_agree_on_time_taker_and_signed_rows() {
    let mut d = setup();
    let config = TradeFeedConfig::new(K::TRADES | K::SPOT | K::MM_ORDERS, 2.try_into().unwrap());
    let (mut plan, reader) = FeedScope::new(config);
    plan.charts.insert("BTCUSDT".into());
    set(&mut d, &plan);
    let mut p = trades_payload_with_all_history_sections(10, 0);
    p.pop();
    p.extend_from_slice(&[17; 20]);
    p.push(2);
    assert!(d.client_new_data_trades_stream(&p, 1000, Some(45000.0), Some(345), &mut vec![]));
    let b = reader.try_recv().unwrap();
    assert!(!b.gap_before && !b.resend);
    let sections: Vec<_> = b.sections().collect();
    assert_eq!(sections.len(), 3);
    assert!(d.flush_market_history(mt(45000.0)));
    let r = d.market_history_readers("BTCUSDT").unwrap();
    let mut rows = vec![];
    r.futures_trades.unwrap().copy_last(2, &mut rows);
    assert_eq!(sections[0].rows().next(), Some(TradeRow::Trade(rows[0])));
    assert_eq!(rows[0].time, mt(45000.0 - 345.0 / 1440.0));
    assert_eq!(sections[1].kind(), K::SPOT);
    assert!(matches!(sections[1].rows().next(), Some(TradeRow::Trade(t)) if t.qty == -2.));
    assert_eq!(r.liquidations.unwrap().bounds().len, 1);
    let mut mm = vec![];
    let mut addresses = vec![];
    r.mm_orders.unwrap().copy_last(1, &mut mm);
    r.mm_order_companion.unwrap().copy_last(1, &mut addresses);
    assert_eq!(addresses[0].taker(), &[17;20]);
    assert_eq!(sections[2].rows().next(), Some(TradeRow::MarketMaker {
        time: mm[0].time, volume: 5., q: -4., companion: Some(addresses[0]),
    }));
}

#[test]
fn background_chart_transitions_preserve_analytics_and_release_old_rings() {
    let mut d = setup();
    let (mut plan, reader) = FeedScope::new(TradeFeedConfig::new(K::TRADES, 2.try_into().unwrap()).with_analytics());
    let mut old = None;
    for n in 1..=3 {
        plan.charts.clear();
        if n == 2 { plan.charts.insert("BTCUSDT".into()); }
        set(&mut d, &plan);
        live(&mut d, &trades_payload_with_all_history_sections(n, 0));
        assert!(reader.try_recv().is_some());
        assert!(d.flush_market_history(mt(45000.0)));
        let r = d.market_history_readers("BTCUSDT").unwrap();
        assert!(r.candles_5m.is_some());
        assert_eq!(r.futures_trades.is_some(), n == 2);
        if n == 2 {
            let archive = crate::commands::market_history::MarketHistoryArchive::default();
            let _ = d.apply_market_history_archive_async("BTCUSDT".into(), archive).unwrap().recv().unwrap();
            assert!(reader.try_recv().is_none());
        }
        if n == 2 { old = r.futures_trades; }
        assert_eq!(r.last_prices.is_some(), n == 2);
        let volumes = d.snapshot().market_history_rolling_volumes("BTCUSDT", mt(45000.0)).unwrap();
        assert_eq!(volumes.one_minute.total_value(), 100. * f64::from(n));
    }
    assert_eq!(old.unwrap().bounds().len, 1);
}

#[test]
fn late_recovery_local_overrun_and_reconnect_are_distinguishable() {
    let mut d = setup();
    let (plan, reader) = FeedScope::new(TradeFeedConfig::new(K::TRADES, 2.try_into().unwrap()));
    set(&mut d, &plan);
    let send = |d: &mut EventDispatcher, n| live(d, &trades_payload_with_market_sections(n, &[0]));
    send(&mut d, 10);
    send(&mut d, 12);
    let resend = trades_resend_response_payload(&trades_payload_with_market_sections(11, &[0]));
    for _ in 0..2 {
        assert!(d.client_new_data_trades_resend_response(&resend, 1300, Some(45000.), Some(0), &mut vec![]));
    }
    let oldest = reader.try_recv().unwrap();
    assert!(oldest.gap_before && !oldest.resend);
    let late = reader.try_recv().unwrap();
    assert!(late.resend && !late.gap_before);
    assert!(reader.try_recv().is_none());
    send(&mut d, 14);
    assert!(!reader.try_recv().unwrap().gap_before);
    for t in 1..=5 { d.trades.tick(50, t * 2000); }
    send(&mut d, 15);
    assert!(reader.try_recv().unwrap().gap_before);
    d.trades.full_reset_at(20000);
    send(&mut d, 1);
    assert!(reader.try_recv().unwrap().gap_before);
    send(&mut d, 2);
    assert!(!reader.try_recv().unwrap().gap_before);
}

#[test]
fn chart_only_rows_never_leak_into_an_mm_only_feed() {
    let mut d = setup();
    let config = TradeFeedConfig::new(K::MM_ORDERS, 1.try_into().unwrap()).for_markets(["ETHUSDT"]);
    let (mut plan, reader) = FeedScope::new(config);
    plan.charts.insert("BTCUSDT".into());
    set(&mut d, &plan);
    let mut p = trades_payload_with_all_history_sections(1, 0);
    p.pop();
    push_trades_section(&mut p, 1, 1, &[(4, 10., 1.), (5, -20., 2.)]);
    p.push(0);
    live(&mut d, &p);
    let batch = reader.try_recv().unwrap();
    assert_eq!(batch.sections().count(), 1);
    let section = batch.sections().next().unwrap();
    assert_eq!(section.market(), "ETHUSDT");
    assert_eq!(section.rows().len(), 2);
    assert!(matches!(section.rows().last(), Some(TradeRow::MarketMaker { volume: -20., companion: None, .. })));
    assert!(d.flush_market_history(mt(45000.)));
    assert!(d.market_history_readers("ETHUSDT").is_none());
    assert_eq!(d.market_history_readers("BTCUSDT").unwrap().mm_orders.unwrap().bounds().len, 1);
}

#[test]
fn short_tapes_do_not_change_feed_scope_or_drop_recording() {
    let mut d = setup();
    let (mut plan, reader) = FeedScope::new(
        TradeFeedConfig::new(K::TRADES, 2.try_into().unwrap()).with_analytics()
    );
    d.set_full_markets(Some(Arc::new(["ETHUSDT".into()].into())));
    set(&mut d, &plan);
    assert!(d.flush_market_history(mt(45000.0)));
    assert!(d.market_history_readers("ETHUSDT").unwrap().futures_trades.is_none());
    plan.charts.insert("BTCUSDT".into());
    set(&mut d, &plan);
    live(&mut d, &trades_payload_with_market_sections(1, &[0, 1]));
    assert!(d.flush_market_history(mt(45000.0)));
    let tape = d.market_history_readers("BTCUSDT").unwrap().futures_trades.unwrap();
    assert_eq!(tape.capacity(), 2_000);
    assert_eq!(reader.try_recv().unwrap().sections().count(), 2);
    d.set_full_markets(None);
    assert!(d.flush_market_history(mt(45000.0)));
    assert!(tape.capacity() > 2_000);
    assert!(d.market_history_readers("ETHUSDT").unwrap().futures_trades.is_none());
}

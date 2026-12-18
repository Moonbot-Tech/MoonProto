//! Read-only live check, also included in the full profile with trade-feed.
use super::*;
use moonproto::{TradeFeedConfig, TradeRow, TradeRowKinds};

#[test]
#[ignore = "requires a live core with trades on the configured market"]
fn fire_test_trade_feed() {
    let _guard = firetest_live_test_lock();
    let cfg = FireConfig::load_required();
    let keys = parse_key_info(&cfg.key_b64).expect("invalid FireTest key").keys;
    check(&cfg, keys);
}

pub(super) fn check(cfg: &FireConfig, keys: ImportedKeys) {
    let client = MoonClient::connect_blocking(
        ClientConfig::new(&cfg.host, cfg.port, keys.master_key, keys.mac_key)
            .with_application(TEST_APPLICATION_ID, "MoonProto SDK tests")
            .with_transport_mode(cfg.transport_mode).with_client_id(rand::random()),
        ConnectConfig::new(InitConfig { subscribe_logs: false, ..InitConfig::default() })
            .with_connect_timeout(cfg.connect_timeout),
        cfg.connect_timeout + cfg.wait,
    ).expect("live recorder connection");
    let market = cfg.market.as_str();
    let config = || TradeFeedConfig::new(TradeRowKinds::TRADES, 1024.try_into().unwrap()).for_markets([market]);
    let mut feed = client.streams().subscribe_trade_feed(config()).unwrap();
    for phase in ["record", "background", "open", "closed"] {
        match phase {
            "background" => feed = client.streams().subscribe_trade_feed(config().with_analytics()).unwrap(),
            "open" => client.streams().set_trade_charts([market]).unwrap(),
            "closed" => client.streams().set_trade_charts([] as [&str; 0]).unwrap(),
            _ => {}
        }
        let deadline = Instant::now() + cfg.candles_timeout;
        let mut seen = Vec::new();
        let mut retained = Vec::new();
        loop {
            assert!(Instant::now() < deadline, "trade feed failed at {phase}, rows={}", seen.len());
            std::thread::sleep(PUMP_SLICE);
            client.drain_events();
            while let Some(batch) = feed.try_recv() {
                for section in batch.sections() {
                    assert_eq!(section.market(), market);
                    assert_eq!(section.kind(), TradeRowKinds::TRADES);
                    for row in section.rows() {
                        let TradeRow::Trade(row) = row else { panic!("unexpected heat map row") };
                        assert!(row.price > 0.0 && row.time != moonproto::MoonTime::ZERO);
                        seen.push(row);
                    }
                }
            }
            if seen.is_empty() { continue }
            let snapshot = client.snapshot().unwrap();
            let readers = snapshot.market_history_readers(market);
            if phase == "record" {
                assert!(readers.is_none());
                break;
            }
            let Some(r) = readers else { continue };
            let Some(stats) = snapshot.market_history_derived_snapshot_now(market) else { continue };
            if stats.trade_volumes.one_minute.total_value() <= 0.0 { continue }
            if phase == "open" {
                let Some(tape) = r.futures_trades else { continue };
                retained.clear();
                tape.copy_last(256, &mut retained);
                if retained.iter().any(|row| seen.contains(row)) { break }
            } else if r.futures_trades.is_none() {
                assert!(r.last_prices.is_none() && r.mm_orders.is_none() && r.candles_5m.is_some());
                break;
            }
        }
        println!("OK: live recording {phase}, {market}, {} rows", seen.len());
    }
    client.streams().unsubscribe_all_trades().unwrap();
    client.disconnect().unwrap();
    client.wait_finished().unwrap();
}

//! Live-server integration smoke test for the public `MoonClient` happy path.
//!
//! Run:
//! ```powershell
//! $env:MOONPROTO_LIVE_SERVER = "HOST:PORT"
//! $env:MOONPROTO_KEY = "<exported MoonBot key>"
//! cargo test --test integration_smoke -- --ignored --nocapture
//! ```
//!
//! This test intentionally uses the same API shape expected from desktop/UI
//! apps: one `MoonClient`, no manual pump duration, no low-level dispatcher.

use std::env;
use std::thread;
use std::time::{Duration, Instant};

use moonproto::state::{BalanceEvent, OrderBookEvent};
use moonproto::{
    parse_key_info, ClientConfig, ConnectConfig, Event, ExchangeCode, InitConfig,
    InitialStrategies, LifecycleEvent, MoonClient, TradesStreamMode,
};

const TEST_APPLICATION_ID: u64 = 0x827C_928F_5108_15CF;

const STREAM_DURATION_SECS: u64 = 15;

#[test]
fn application_identity_is_required_by_every_connect_entry_point() {
    let cfg = ClientConfig::new("127.0.0.1", 9, [0; 16], [0; 16]).without_ntp();
    let mut edited = cfg.clone().with_application(TEST_APPLICATION_ID, "MoonProto SDK tests");
    edited.application.id = 0; // Public fields must not bypass validation.
    let invalid = [
        cfg.clone(),
        cfg.clone().with_application(0, "My application"),
        cfg.clone().with_application(0xA282_6717_CAB9_E37E, "Renamed default"),
        cfg.clone().with_application(TEST_APPLICATION_ID, ""),
        cfg.with_application(TEST_APPLICATION_ID, " \t\n\u{2003}"),
        edited,
    ];
    for cfg in invalid {
        for entry in 0..3 {
            let result = std::panic::catch_unwind(|| {
                let connect = ConnectConfig::new(InitConfig::default());
                match entry {
                    0 => MoonClient::connect(cfg.clone(), connect),
                    1 => MoonClient::connect_with_sink(cfg.clone(), connect, moonproto::MoonEventSink::callback(|_| {})),
                    _ => MoonClient::connect_blocking(cfg.clone(), connect, Duration::ZERO),
                }
            });
            let panic = match result {
                Err(panic) => panic,
                Ok(_) => panic!("connect entry {entry} accepted invalid identity {:?}", cfg.application),
            };
            let message = panic.downcast_ref::<&str>().copied()
                .or_else(|| panic.downcast_ref::<String>().map(String::as_str)).unwrap();
            assert!(message.contains("ClientConfig::with_application"), "{message}");
        }
    }
}

#[test]
fn report_clock_is_public_without_diagnostics_and_waits_for_ping() {
    let client = MoonClient::connect(
        ClientConfig::new("127.0.0.1", 9, [0; 16], [0; 16])
            .with_application(TEST_APPLICATION_ID, "MoonProto SDK tests").without_ntp(),
        ConnectConfig::new(InitConfig { subscribe_logs: false, ..InitConfig::default() }),
    ).unwrap();
    assert_eq!(client.server_time_delta_ms(), None);
    assert_eq!(client.server_utc_offset_minutes(), None);
    let clock: Option<moonproto::ServerClock> = client.server_clock();
    assert_eq!(clock, None);
    // Type-check the public conversion surface in a normal downstream build.
    if let Some(clock) = clock {
        let _: Option<moonproto::MoonTime> = clock.report_millis_to_utc(1);
        let _: Option<moonproto::MoonTime> = clock.report_seconds_to_utc(1);
    }
    client.disconnect().unwrap();
    client.wait_finished().unwrap();
    assert_eq!(client.server_clock(), None);
    assert_eq!(client.server_utc_offset_minutes(), None);
}

#[test]
fn exchange_code_stable_id_is_public_without_diagnostics() {
    assert_eq!(ExchangeCode::Binance.stable_id(), 3);
    assert_eq!(ExchangeCode::FBinance.stable_id(), 4);
    assert_eq!(ExchangeCode::FBybit.stable_id(), 2);
    assert_eq!(ExchangeCode::OKX.stable_id(), 14);
    assert_eq!(ExchangeCode::FOKX.stable_id(), 15);
    assert_eq!(ExchangeCode::OKX.name(), "OKX");
    assert_eq!(ExchangeCode::FOKX.name(), "FOKX");
}

fn wait_ready(client: &MoonClient, timeout: Duration) -> Vec<LifecycleEvent> {
    let deadline = Instant::now() + timeout;
    let mut lifecycle = Vec::new();
    while Instant::now() < deadline {
        for event in client.drain_lifecycle_events() {
            if let LifecycleEvent::ConnectFailed { error } = &event {
                panic!("FAIL: MoonClient connect/init failed: {error}");
            }
            let ready = matches!(event, LifecycleEvent::Ready);
            lifecycle.push(event);
            if ready {
                return lifecycle;
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("FAIL: MoonClient did not emit Ready within {timeout:?}; lifecycle={lifecycle:?}");
}

fn load_env() -> Option<(String, u16, String)> {
    let server = env::var("MOONPROTO_LIVE_SERVER").ok()?;
    let (ip, port_str) = server.rsplit_once(':')?;
    let port: u16 = port_str.parse().ok()?;
    let key_b64 = env::var("MOONPROTO_KEY").ok()?;
    Some((ip.to_string(), port, key_b64))
}

#[test]
#[ignore = "live-server required; set MOONPROTO_LIVE_SERVER + MOONPROTO_KEY env"]
fn runtime_smoke_full_happy_path() {
    let (ip, port, key_b64) = match load_env() {
        Some(v) => v,
        None => {
            eprintln!("RUNTIME_SMOKE_SKIP: env MOONPROTO_LIVE_SERVER + MOONPROTO_KEY not set");
            return;
        }
    };

    println!("=== MoonClient smoke starting against {ip}:{port} ===");
    let info = parse_key_info(&key_b64).expect("invalid MOONPROTO_KEY");
    println!("OK: key_import label={}", info.display_name);

    let cfg = ClientConfig::new(&ip, port, info.keys.master_key, info.keys.mac_key)
        .with_application(TEST_APPLICATION_ID, "MoonProto SDK tests");
    let init = InitConfig {
        subscribe_logs: true,
        initial_strategies: Some(InitialStrategies::new(0, Vec::new())),
        subscribe_trades: Some(TradesStreamMode::TradesOnly),
        subscribe_orderbooks: vec!["BTCUSDT".to_string()],
        step_timeout: None,
    };
    let client = MoonClient::connect(
        cfg,
        ConnectConfig::new(init).with_connect_timeout(Duration::from_secs(15)),
    )
    .expect("FAIL: MoonClient::connect failed to start runtime");

    let lifecycle = wait_ready(&client, Duration::from_secs(20));
    assert!(
        lifecycle
            .iter()
            .any(|event| matches!(event, LifecycleEvent::Connected { fresh: true })),
        "FAIL: MoonClient did not expose initial Connected lifecycle event: {lifecycle:?}"
    );
    println!("OK: lifecycle_events {:?}", lifecycle);

    let snapshot = client
        .snapshot()
        .expect("FAIL: no initial MoonStateSnapshot after connect");
    assert!(
        snapshot.markets().market_count() > 0,
        "FAIL: markets are empty after Init"
    );
    assert!(
        snapshot.markets().indexes_synchronized(),
        "FAIL: market indexes gate is closed after Init"
    );
    println!(
        "OK: initial_snapshot markets={} orders={} total_pnl={} strategies={}",
        snapshot.markets().market_count(),
        snapshot.orders().len(),
        snapshot.balances().global().total_pnl,
        snapshot.strategy_snapshots().count()
    );

    client
        .balances()
        .refresh()
        .expect("FAIL: MoonClient balances().refresh failed");
    let balance_deadline = Instant::now() + Duration::from_secs(15);
    let mut balance_events = 0u32;
    while Instant::now() < balance_deadline {
        for event in client.drain_events() {
            if let Event::Balance(BalanceEvent::SnapshotApplied { .. }) = event {
                balance_events += 1;
                break;
            }
        }
        if balance_events > 0 {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert!(
        balance_events > 0,
        "FAIL: no full balance snapshot after request_balance_snapshot"
    );
    let snapshot = client
        .snapshot()
        .expect("FAIL: no snapshot after balance refresh");
    let global = snapshot.balances().global();
    assert!(
        [global.btc_balance_total, global.btc_balance_locked, global.btc_balance_full,
            global.special_coin_balance, global.total_pnl].iter().all(|value| value.is_finite()),
        "FAIL: maintained global balances contain non-finite values after balance refresh"
    );
    println!(
        "OK: maintained_balance_state events={balance_events} btc_total={:.8} btc_full={:.8} special_coin={:.8}",
        global.btc_balance_total, global.btc_balance_full, global.special_coin_balance
    );

    let mut trades_packets = 0u32;
    let mut orderbook_applied = 0u32;
    let deadline = Instant::now() + Duration::from_secs(STREAM_DURATION_SECS);

    while Instant::now() < deadline {
        for event in client.drain_events() {
            match event {
                Event::Trade(_) => trades_packets += 1,
                Event::OrderBook(OrderBookEvent::Apply { .. }) => orderbook_applied += 1,
                _ => {}
            }
        }
        thread::sleep(Duration::from_millis(50));
    }

    println!("streaming stats: trades={trades_packets} books={orderbook_applied}");
    assert!(
        trades_packets > 0,
        "FAIL: 0 Trades packets in {STREAM_DURATION_SECS}s"
    );
    println!("OK: trades_stream ({trades_packets} packets)");
    assert!(
        orderbook_applied > 0,
        "FAIL: 0 OrderBook Apply events in {STREAM_DURATION_SECS}s"
    );
    println!("OK: order_book_stream ({orderbook_applied} apply events)");
    client
        .disconnect()
        .expect("FAIL: MoonClient::disconnect failed");
    client
        .wait_finished()
        .expect("FAIL: MoonClient::wait_finished failed");
    println!("OK: stop");
    println!("\nRUNTIME_SMOKE_PASS: MoonClient happy path passed against {ip}:{port}");
}

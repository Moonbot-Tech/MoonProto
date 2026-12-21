//! The scenario runs in the calculator's virtual account. No live strategy or order commands.
use super::*;
use moonproto::{
    BacktestError, BacktestId, BacktestInput, BacktestResult, BacktestSource, BacktestState, BacktestTicket, MoonBacktest,
};

const START_US: i64 = 1_700_000_000_000_000;
const SHORT_US: i64 = 5_000_000;

#[test]
#[ignore = "live core with the backtest calculator required"]
fn fire_test_backtest() {
    let _guard = firetest_live_test_lock();
    let cfg = FireConfig::load_required();
    let keys = parse_key_info(&cfg.key_b64).expect("invalid FireTest key").keys;
    check(&cfg, keys);
}

fn settings(snapshot: &MoonStateSnapshot, depth: f64, duration_us: i64) -> Vec<u8> {
    let mut fields = StrategyFields::new();
    fields.insert("SignalType", FieldValue::String("MoonStrike".into()));
    fields.insert("StrategyName", FieldValue::String("FireTest Strike".into()));
    for (name, value) in [
        ("MStrikeDepth", depth), ("MStrikeAdd15minDelta", 0.0), ("MStrikeVolume", 0.01),
        ("MStrikeBuyLevel", 0.0), ("MStrikeSellLevel", 80.0), ("OrderSize", 90.0),
        ("Delta2_Max", 100.0), ("Delta_3h_Max", 100.0),
    ] {
        fields.insert(name, FieldValue::Double(value));
    }
    for name in ["AutoBuy", "AutoSell", "MStrikeBuyRelative"] {
        fields.insert(name, FieldValue::Bool(true));
    }
    let row = StrategySnapshot::new(1, 1, (START_US / 1000) as u64, true, StrategyKind::MOON_STRIKE, "", fields);
    let profile = snapshot.backtest_strategies(&[row]).expect("missing core strategy schema");

    // Calculator v1. Fixed seed, clock phase, latency bounds and funds make replay deterministic.
    let end = START_US + duration_us;
    let mut data = Vec::new();
    for n in [42i64, START_US, START_US, end] { data.extend(n.to_le_bytes()); }
    for n in [6u32, 0] { data.extend(n.to_le_bytes()); }
    for n in [1000f64, 0.0, 0.0] { data.extend(n.to_le_bytes()); }
    for n in [0u32, 0, 4000, 4000, 1000, 2000, 3000, 5000] { data.extend(n.to_le_bytes()); }
    data.extend(profile);
    data.extend(1u16.to_le_bytes()); // Active strategy count
    data.extend(1u64.to_le_bytes()); // Strategy ID
    data.extend(1u16.to_le_bytes()); // One synthetic spot market
    for name in ["ETHUSDT", "Bybit"] {
        data.extend((name.len() as u16).to_le_bytes());
        data.extend(name.as_bytes());
    }
    data.push(8); // Move orders in place
    for n in [0.01f64, 0.001, 0.001, 1.0, 1.0, 1.0] { data.extend(n.to_le_bytes()); }
    data.extend(1u16.to_le_bytes()); // One tape
    data.extend(101u64.to_le_bytes());
    data.extend([0; 9]); // Market 0, source 0, trades, UTC
    data.extend(START_US.to_le_bytes());
    data.extend(end.to_le_bytes());
    data.extend(0u16.to_le_bytes()); // No profile overrides
    data
}

fn wait<T>(mut ticket: BacktestTicket<T>, deadline: Instant) -> Result<T, BacktestError> {
    loop {
        if let Some(value) = ticket.try_result()? { return Ok(value); }
        assert!(Instant::now() < deadline, "backtest reply timed out");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn result(bt: &MoonBacktest, id: BacktestId, deadline: Instant) -> BacktestResult {
    loop {
        match wait(bt.get(id).unwrap(), deadline).expect("get backtest") {
            BacktestState::Running(_) => std::thread::sleep(PUMP_SLICE),
            BacktestState::Complete(reply) => return reply,
            BacktestState::Cancelled => panic!("unexpected cancellation"),
        }
    }
}

pub(super) fn check(cfg: &FireConfig, keys: ImportedKeys) {
    let _loss = ErrEmuGuard::set(0);
    let connect = || MoonClient::connect_blocking(
        ClientConfig::new(&cfg.host, cfg.port, keys.master_key, keys.mac_key)
            .with_application(TEST_APPLICATION_ID, "MoonProto SDK tests")
            .with_transport_mode(cfg.transport_mode).with_client_id(rand::random()),
        ConnectConfig::new(InitConfig { subscribe_logs: false, ..InitConfig::default() })
            .with_connect_timeout(cfg.connect_timeout),
        cfg.connect_timeout + cfg.wait,
    ).expect("backtest connection");
    let client = connect();
    let snapshot = client.snapshot().unwrap();
    let info = snapshot.server_info();
    println!("FIRETEST backtest core={:?} {:?}", info.server_version, info.version_suffix);
    let mut tape = Vec::new();
    for (ms, price, qty) in [(0, 100f32, 1f32), (300, 90., -1.), (320, 89., -1.), (350, 100., 1.)] {
        tape.extend(((START_US / 1000 + ms) as f64).to_le_bytes());
        tape.extend(price.to_le_bytes());
        tape.extend(qty.to_le_bytes());
    }
    let before = client.err_emu_diagnostics_snapshot();
    let a = BacktestId::random();
    let low = settings(&snapshot, 5.0, SHORT_US);
    let sources = [BacktestSource::Trades(&tape)];
    let deadline = Instant::now() + cfg.connect_timeout;
    let bt = client.backtest();
    wait(bt.start(a, BacktestInput::Sources(&sources), &low).unwrap(), deadline).expect("start backtest");
    let first = result(&bt, a, deadline);
    assert_wide_transfer("backtest", &client, &before);

    // Summary v1 counts, one closed deal and two fill events in the chart annotations.
    let summary = first.summary();
    assert_eq!(summary[0], 1);
    assert_eq!(u64::from_le_bytes(summary[25..33].try_into().unwrap()), 4);
    assert_eq!(u64::from_le_bytes(summary[33..41].try_into().unwrap()), 1);
    assert_eq!(f64::from_le_bytes(summary[49..57].try_into().unwrap()), 1000.0);
    let deal = first.deals();
    assert_eq!(deal.len(), 124);
    assert_eq!(deal[43], 1);
    let events = first.annotations();
    assert_eq!(events.len() as u64, 88 * u64::from_le_bytes(summary[41..49].try_into().unwrap()));
    let mut fills = events.chunks_exact(88).filter(|event| event[58] == 11);
    for (side, time, price) in [(0, 320_000, 90.0), (1, 350_000, 97.19)] {
        let fill = fills.next().expect("missing fill annotation");
        let offset = side * 8;
        assert_eq!(fill[59] as usize, side);
        assert_eq!(i64::from_le_bytes(fill[..8].try_into().unwrap()), START_US + time);
        assert!((f64::from_le_bytes(fill[64..72].try_into().unwrap()) - price).abs() < 1e-8);
        assert_eq!(fill[..8], deal[44 + offset..52 + offset]);
        assert_eq!(fill[64..72], deal[60 + offset..68 + offset]);
    }
    assert!(fills.next().is_none());
    client.disconnect().unwrap();
    client.wait_finished().unwrap();

    // A new connection must recover the original run by ID, without resending the tape.
    let client = connect();
    let bt = client.backtest();
    let deadline = Instant::now() + cfg.connect_timeout;
    assert_eq!(result(&bt, a, deadline), first);
    let b = BacktestId::random();
    let high = settings(&snapshot, 12.0, SHORT_US);
    wait(bt.start(b, BacktestInput::Reuse(a), &high).unwrap(), deadline).expect("reuse tape");
    assert!(result(&bt, b, deadline).deals().is_empty());
    assert_eq!(result(&bt, a, deadline), first);
    let again = BacktestId::random();
    wait(bt.start(again, BacktestInput::Reuse(b), &low).unwrap(), deadline).expect("repeat first strategy");
    assert_eq!(result(&bt, again, deadline), first);
    assert!(matches!(wait(bt.get(a).unwrap(), deadline), Err(BacktestError::Core { code: 404, .. })));
    println!("OK: FIRETEST backtest replay 1/0/1, reconnect and result expiry");

    // Extend only the simulated clock. Stop as soon as we observe progress.
    let long = BacktestId::random();
    let extended = settings(&snapshot, 12.0, 30 * 86_400_000_000);
    wait(bt.start(long, BacktestInput::Reuse(again), &extended).unwrap(), deadline).expect("start cancellation case");
    let progress = loop {
        let BacktestState::Running(p) = wait(bt.get(long).unwrap(), deadline).unwrap() else {
            panic!("backtest finished before cancellation");
        };
        if p > 0 { break p; }
        std::thread::sleep(PUMP_SLICE);
    };
    wait(bt.stop(long).unwrap(), deadline).expect("stop backtest");
    loop {
        match wait(bt.get(long).unwrap(), deadline).unwrap() {
            BacktestState::Running(_) => std::thread::sleep(PUMP_SLICE),
            BacktestState::Cancelled => break,
            BacktestState::Complete(_) => panic!("backtest finished before Stop took effect"),
        }
    }
    assert_eq!(result(&bt, again, deadline), first);
    println!("OK: FIRETEST backtest progress={progress}/10000, cancelled, previous result intact");
    client.disconnect().unwrap();
    client.wait_finished().unwrap();
}

use super::*;

#[test]
#[ignore = "restarts the connected N10 test core process; requires allow_mutation=true"]
fn fire_test_core_restart() {
    let _guard = firetest_live_test_lock();
    let cfg = FireConfig::load_required();
    assert!(cfg.allow_mutation, "process restart requires a test core with mutation enabled");
    let keys = parse_key_info(&cfg.key_b64).expect("invalid FireTest key").keys;
    let _loss = ErrEmuGuard::set(0);
    let history = MarketHistoryConfig {
        futures_trades_capacity: 500_000, spot_trades_capacity: 500_000,
        liquidation_capacity: 0, mm_orders_capacity: 0, last_price_capacity: 0,
        mini_candles_capacity: 0, candles_5m_capacity: 0,
    };
    let clients: Vec<_> = (0..2).map(|_| MoonClient::connect(
        ClientConfig::new(&cfg.host, cfg.port, keys.master_key, keys.mac_key)
            .with_application(TEST_APPLICATION_ID, "MoonProto SDK tests")
            .with_transport_mode(cfg.transport_mode).with_client_id(rand::random())
            .with_market_history(MarketHistorySizing::fixed(history)),
        ConnectConfig::new(InitConfig { subscribe_logs: false, ..InitConfig::default() })
            .with_connect_timeout(cfg.connect_timeout),
    ).expect("restart: connect")).collect();
    let mut retained = Vec::new();
    for client in &clients {
        client.streams().subscribe_trades_for(TradesStreamMode::TradesOnly, [&cfg.market]).unwrap();
        let deadline = Instant::now() + cfg.connect_timeout + cfg.wait;
        let mut initial_full = false;
        loop {
            initial_full |= client.drain_events().into_iter()
                .any(|event| matches!(event, Event::Strat(StratEvent::SnapshotFull { .. })));
            if let Some(snapshot) = client.snapshot() {
                let schema_revision = snapshot.strats().strategy_schema_revision();
                if initial_full && schema_revision > 0 && snapshot.identity_is_current() && snapshot.settings().client_settings.is_some()
                    && snapshot.settings().shared_config.is_some() {
                    let market = snapshot.markets().get(&cfg.market).expect("restart: market");
                    if let Some(readers) = snapshot.market_history_readers_for(&market) {
                        if let Some(reader) = readers.futures_trades.or(readers.spot_trades) {
                            let mut rows = Vec::new();
                            reader.copy_last(1, &mut rows);
                            if let Some(row) = rows.first().copied() {
                                retained.push((market, row, snapshot.auth_info().cloned(), schema_revision));
                                break;
                            }
                        }
                    }
                }
            }
            assert!(Instant::now() < deadline, "restart: initial identity/settings/trades/strategies not ready, full={initial_full}");
            std::thread::sleep(PUMP_SLICE);
        }
        client.drain_lifecycle_events();
        client.drain_events();
    }
    let uid = clients[0].settings().request_core_restart().unwrap();
    let deadline = Instant::now() + Duration::from_secs(240);
    let mut connected = [false; 2];
    let mut restarted = [false; 2];
    let mut settings = [false; 2];
    let mut shared_config = [false; 2];
    let mut identity = [false; 2];
    let mut schema = [false; 2];
    let mut strategies = [false; 2];
    loop {
        for (i, client) in clients.iter().enumerate() {
            for event in client.drain_lifecycle_events() {
                match event {
                    LifecycleEvent::Connected { fresh: false } => {
                        connected[i] = true;
                        settings[i] = false;
                        shared_config[i] = false;
                        identity[i] = false;
                        schema[i] = false;
                        strategies[i] = false;
                    }
                    LifecycleEvent::ServerRestart => restarted[i] = true,
                    LifecycleEvent::MarketChanged { .. } => panic!("ordinary restart changed the market"),
                    _ => {}
                }
            }
            for event in client.drain_events() {
                match event {
                    Event::Settings(SettingsEvent::CoreRestartResult { request_uid, error }) if request_uid == uid =>
                        assert!(error.is_empty(), "restart rejected: {error}"),
                    Event::Settings(SettingsEvent::ClientSettingsUpdated) if connected[i] => settings[i] = true,
                    Event::Settings(SettingsEvent::SharedConfigUpdated) if connected[i] => shared_config[i] = true,
                    Event::Strat(StratEvent::SchemaApplied { .. }) if connected[i] => schema[i] = true,
                    Event::Strat(StratEvent::SnapshotFull { .. }) if connected[i] => strategies[i] = true,
                    Event::IdentityUpdated if connected[i] => {
                        identity[i] |= client.snapshot().is_some_and(|snapshot| snapshot.identity_is_current());
                    }
                    _ => {}
                }
            }
        }
        if (0..2).all(|i| connected[i] && restarted[i] && settings[i] && shared_config[i] && identity[i]
            && schema[i] && strategies[i]) { break; }
        assert!(Instant::now() < deadline,
            "restart: recovery timed out; connected={connected:?}, restart={restarted:?}, identity={identity:?}, settings={settings:?}, shared={shared_config:?}, schema={schema:?}, full={strategies:?}");
        std::thread::sleep(PUMP_SLICE);
    }
    for (i, client) in clients.iter().enumerate() {
        let snapshot = client.snapshot().unwrap();
        let revision = snapshot.strats().strategy_schema_revision();
        assert!(revision > retained[i].3, "restart client {i}: stale strategy schema");
        println!("OK: restart client {i}: strategy schema {} -> {revision}, full strategy list received", retained[i].3);
        assert!(snapshot.identity_is_current());
        assert!(snapshot.auth_info().is_some(), "fresh AuthCheck payload was not published");
        println!("OK: restart client {i}: fresh AuthCheck received; account_metadata_changed={}",
            snapshot.auth_info() != retained[i].2.as_ref());
        let market = snapshot.markets().get(&cfg.market).unwrap();
        assert!(market.ptr_eq(&retained[i].0), "same-market restart replaced the market handle");
        let readers = snapshot.market_history_readers_for(&market).unwrap();
        let reader = readers.futures_trades.or(readers.spot_trades).unwrap();
        let mut rows = Vec::new();
        reader.copy_last(500_000, &mut rows);
        assert!(rows.contains(&retained[i].1), "pre-restart trade disappeared from the retained ring");
        println!("OK: restart client {i}: fresh version/account, automatic settings, {} retained trades including pre-restart data", rows.len());
        client.disconnect().unwrap();
        client.wait_finished().unwrap();
    }
}

pub(super) fn run_settings_snapshot_check(cfg: &FireConfig, keys: ImportedKeys) {
    use std::io::Read;

    let client = MoonClient::connect(
        ClientConfig::new(&cfg.host, cfg.port, keys.master_key, keys.mac_key)
            .with_application(TEST_APPLICATION_ID, "MoonProto SDK tests")
            .with_transport_mode(cfg.transport_mode)
            .with_client_id(rand::random()),
        ConnectConfig::new(InitConfig {
            subscribe_logs: false,
            ..InitConfig::default()
        })
        .with_connect_timeout(cfg.connect_timeout),
    )
    .expect("settings snapshot: connect");
    let deadline = Instant::now() + cfg.connect_timeout + cfg.wait;
    loop {
        if client
            .drain_lifecycle_events()
            .iter()
            .any(|e| matches!(e, LifecycleEvent::Ready))
        {
            break;
        }
        assert!(Instant::now() < deadline, "settings snapshot: startup timed out");
        std::thread::sleep(PUMP_SLICE);
    }
    let subscriptions = client.active_subscriptions();
    let directory = std::env::var_os("MOONPROTO_FIRETEST_SNAPSHOT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    fs::create_dir_all(&directory).expect("settings snapshot: output directory");
    for attempt in 1..=2 {
        let path = directory.join(format!(
            "moonproto-firetest-snapshot-{:016x}.zip",
            rand::random::<u64>()
        ));
        client
            .settings()
            .download_settings_snapshot(&path)
            .expect("settings snapshot: queue");
        let deadline = Instant::now() + Duration::from_secs(310);
        let bytes = 'wait: loop {
            for event in client.drain_events() {
                match event {
                    Event::Settings(SettingsEvent::SettingsSnapshotDownloaded { path: actual, result })
                        if actual == path =>
                    {
                        break 'wait result.expect("settings snapshot: download and checksum");
                    }
                    Event::Settings(SettingsEvent::VersionUpdate { .. } | SettingsEvent::CoreUpdateResult { .. }) => {
                        panic!("settings snapshot unexpectedly triggered an update");
                    }
                    _ => {}
                }
            }
            assert!(Instant::now() < deadline, "settings snapshot: completion timed out");
            std::thread::sleep(PUMP_SLICE);
        };
        assert!(bytes > 4);
        assert_eq!(fs::metadata(&path).unwrap().len(), bytes);
        let mut signature = [0; 4];
        fs::File::open(&path).unwrap().read_exact(&mut signature).unwrap();
        assert_eq!(signature, *b"PK\x03\x04", "settings snapshot must be a ZIP");
        fs::remove_file(&path).expect("remove confidential FireTest snapshot");
        assert_eq!(client.active_subscriptions(), subscriptions);
        client
            .settings()
            .refresh()
            .expect("settings snapshot: source remains running");
        let deadline = Instant::now() + cfg.wait;
        loop {
            if client
                .drain_events()
                .iter()
                .any(|event| matches!(event, Event::Settings(SettingsEvent::ClientSettingsUpdated)))
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "settings snapshot: source did not answer after download"
            );
            std::thread::sleep(PUMP_SLICE);
        }
        println!("OK: FIRETEST settings snapshot #{attempt}: {bytes} bytes, checksum verified, source alive");
    }
    client.disconnect().expect("settings snapshot: disconnect");
    client.wait_finished().expect("settings snapshot: stop runtime");
}

#[test]
#[ignore = "live Windows core with settings snapshot support required"]
fn fire_test_settings_snapshot() {
    let _guard = firetest_live_test_lock();
    let cfg = FireConfig::load_required();
    let keys = parse_key_info(&cfg.key_b64).expect("invalid FireTest key").keys;
    run_settings_snapshot_check(&cfg, keys);
}

#[test]
#[ignore = "live Linux core with disk telemetry required; read-only"]
fn fire_test_linux_disk() {
    let _guard = firetest_live_test_lock();
    let cfg = FireConfig::load_required();
    let keys = parse_key_info(&cfg.key_b64).expect("invalid FireTest key").keys;
    let _loss = ErrEmuGuard::set(0);
    let client = MoonClient::connect_blocking(
        ClientConfig::new(&cfg.host, cfg.port, keys.master_key, keys.mac_key)
            .with_application(TEST_APPLICATION_ID, "MoonProto SDK tests")
            .with_transport_mode(cfg.transport_mode).with_client_id(rand::random()),
        ConnectConfig::new(InitConfig { subscribe_logs: false, ..InitConfig::default() })
            .with_connect_timeout(cfg.connect_timeout),
        cfg.connect_timeout + cfg.wait,
    ).expect("Linux disk: connect");
    let server = client.server_info().expect("Linux disk: server info");
    println!("FIRETEST core version={:?} suffix={:?}", server.server_version, server.version_suffix);
    // A freshly started core needs two device samples to calculate busy time.
    let deadline = Instant::now() + Duration::from_secs(25);
    let mut reported = None;
    loop {
        for event in client.drain_events() {
            if let Event::KernelHealth(health) = event {
                reported = health.disk_busy_percent.zip(health.disk_used_percent);
            }
        }
        let health = client.snapshot().expect("Linux disk: ready snapshot").kernel_health();
        if let Some((busy, used)) = reported {
            assert!(busy <= 100 && used <= 100);
            if reported == health.disk_busy_percent.zip(health.disk_used_percent) {
                println!("OK: FIRETEST Linux disk event and snapshot agree: disk busy={busy}%, root used={used}%");
                break;
            }
        }
        assert!(Instant::now() < deadline, "Linux disk: event={reported:?}, snapshot={health:?}");
        std::thread::sleep(PUMP_SLICE);
    }
    client.disconnect().unwrap();
    client.wait_finished().unwrap();
}

#[test]
#[ignore = "live Linux core required; reads saved VPS status without starting maintenance"]
fn fire_test_linux_update_status() {
    let _guard = firetest_live_test_lock();
    let cfg = FireConfig::load_required();
    let keys = parse_key_info(&cfg.key_b64).expect("invalid FireTest key").keys;
    let _loss = ErrEmuGuard::set(0);
    let mut previous_host = None;
    for _ in 0..2 {
        let client = MoonClient::connect(
            ClientConfig::new(&cfg.host, cfg.port, keys.master_key, keys.mac_key)
                .with_application(TEST_APPLICATION_ID, "MoonProto SDK tests")
                .with_transport_mode(cfg.transport_mode).with_client_id(rand::random()),
            ConnectConfig::new(InitConfig { subscribe_logs: false, ..InitConfig::default() })
                .with_connect_timeout(cfg.connect_timeout),
        ).expect("Linux status: connect");
        // Queue immediately, including while exchange initialization is still pending.
        let uid = client.settings().linux_update(moonproto::LinuxUpdateAction::GetState, 0).unwrap();
        let deadline = Instant::now() + cfg.connect_timeout;
        let state = 'wait: loop {
            for event in client.drain_events() {
                if let Event::Settings(SettingsEvent::LinuxUpdate { reply_to, error, state }) = event {
                    if reply_to == uid {
                        assert!(error.is_empty(), "Linux status request failed: {error}");
                        break 'wait state;
                    }
                }
            }
            for event in client.drain_lifecycle_events() {
                if let LifecycleEvent::ConnectFailed { error } = event { panic!("Linux status: {error}"); }
            }
            assert!(Instant::now() < deadline, "addressed Linux status timed out");
            std::thread::sleep(PUMP_SLICE);
        };
        assert!(!state.host_id.is_empty());
        assert!(state.count >= -1 && state.revision >= 0);
        if let Some(host) = &previous_host { assert_eq!(&state.host_id, host); }
        previous_host = Some(state.host_id.clone());
        println!("OK: saved Linux status revision={} phase={} packages={} severity={}",
            state.revision, state.phase, state.count, state.severity);
        client.disconnect().unwrap();
        client.wait_finished().unwrap();
    }
}

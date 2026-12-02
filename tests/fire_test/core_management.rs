use super::*;

#[test]
#[ignore = "restarts the connected N10 test core process; requires allow_mutation=true"]
fn fire_test_core_restart() {
    let _guard = firetest_live_test_lock();
    let cfg = FireConfig::load_required();
    assert!(cfg.allow_mutation, "process restart requires a test core with mutation enabled");
    let keys = parse_key_info(&cfg.key_b64).expect("invalid FireTest key").keys;
    let _loss = ErrEmuGuard::set(0);
    let client = MoonClient::connect(
        ClientConfig::new(&cfg.host, cfg.port, keys.master_key, keys.mac_key)
            .with_transport_mode(cfg.transport_mode),
        ConnectConfig::new(InitConfig { subscribe_logs: false, ..InitConfig::default() })
            .with_connect_timeout(cfg.connect_timeout),
    ).expect("restart: connect");
    let deadline = Instant::now() + cfg.connect_timeout + cfg.wait;
    let mut ready = false;
    loop {
        ready |= client.drain_lifecycle_events().iter().any(|event| matches!(event, LifecycleEvent::Ready));
        if ready && client.snapshot().is_some_and(|s|
            s.settings().client_settings.is_some() && s.settings().shared_config.is_some()) { break; }
        assert!(Instant::now() < deadline, "restart: initial core not ready");
        std::thread::sleep(PUMP_SLICE);
    }
    client.drain_events();
    let uid = client.settings().request_core_restart().unwrap();
    let deadline = Instant::now() + Duration::from_secs(240);
    let (mut connected, mut settings, mut shared_config) = (false, false, false);
    loop {
        let reconnected = client.drain_lifecycle_events().iter()
            .any(|event| matches!(event, LifecycleEvent::Connected { fresh: false }));
        if reconnected {
            connected = true;
            settings = false;
            shared_config = false;
            println!("OK: core transport reconnected; waiting for automatic settings recovery");
        }
        for event in client.drain_events() {
            match event {
                Event::Settings(SettingsEvent::CoreRestartResult { request_uid, error }) if request_uid == uid =>
                    assert!(error.is_empty(), "restart rejected: {error}"),
                Event::Settings(SettingsEvent::ClientSettingsUpdated) if connected => settings = true,
                Event::Settings(SettingsEvent::SharedConfigUpdated) if connected => shared_config = true,
                _ => {}
            }
        }
        if settings && shared_config { break; }
        assert!(Instant::now() < deadline,
            "restart: automatic recovery timed out; connected={connected}, settings={settings}, shared_config={shared_config}");
        std::thread::sleep(PUMP_SLICE);
    }
    client.disconnect().unwrap();
    client.wait_finished().unwrap();
    println!("OK: core reconnected and both settings snapshots recovered without application refresh requests");
}

pub(super) fn run_settings_snapshot_check(cfg: &FireConfig, keys: ImportedKeys) {
    use std::io::Read;

    let client = MoonClient::connect(
        ClientConfig::new(&cfg.host, cfg.port, keys.master_key, keys.mac_key)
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

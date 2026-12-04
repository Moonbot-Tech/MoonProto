use super::*;
use moonproto::{BaseCurrency, NewOrderParams, OrderSide};

fn connect(cfg: &FireConfig, keys: ImportedKeys, sizing: MarketHistorySizing) -> MoonClient {
    println!("SPOT connecting");
    MoonClient::connect_blocking(
        ClientConfig::new(&cfg.host, cfg.port, keys.master_key, keys.mac_key)
            .with_application(TEST_APPLICATION_ID, "MoonProto SDK tests")
            .with_transport_mode(cfg.transport_mode).with_market_history(sizing),
        ConnectConfig::new(InitConfig::default())
            .with_connect_timeout(cfg.connect_timeout),
        cfg.connect_timeout + cfg.wait,
    ).expect("spot client must initialize")
}

fn wait(label: &str, mut ready: impl FnMut() -> bool) {
    println!("SPOT waiting: {label}");
    let deadline = Instant::now() + Duration::from_secs(180);
    while !ready() {
        assert!(Instant::now() < deadline, "spot currency timeout: {label}");
        std::thread::sleep(PUMP_SLICE);
    }
}

fn wait_action(client: &MoonClient, ticket: moonproto::EngineActionTicket) -> moonproto::EngineActionEvent {
    let mut result = None;
    wait("addressed action reply", || {
        for event in client.drain_events() {
            if let Event::EngineAction(action) = event {
                if ticket.matches(&action) { result = Some(action); }
            }
        }
        result.is_some()
    });
    result.unwrap()
}

fn switch(a: &MoonClient, b: &MoonClient, currency: BaseCurrency) {
    let revisions = [a.snapshot_revision().unwrap(), b.snapshot_revision().unwrap()];
    for client in [a, b] { client.drain_lifecycle_events(); }
    let mut changed = [false; 2];
    let mut ready = [false; 2];
    let ticket = a.settings().set_spot_currency(currency).unwrap();
    wait("both clients automatically reinitialize", || {
        for (index, client) in [a, b].into_iter().enumerate() {
            for event in client.drain_lifecycle_events() {
                match event {
                    LifecycleEvent::MarketChanged { current, .. } => {
                        assert_eq!(current.base_currency_code, Some(currency));
                        println!("SPOT client={index} new currency={}", currency.name());
                        changed[index] = true;
                    }
                    LifecycleEvent::Ready if changed[index] => {
                        println!("SPOT client={index} Ready");
                        ready[index] = true;
                    }
                    LifecycleEvent::ConnectFailed { error } => panic!("spot reinit: {error}"),
                    _ => {}
                }
            }
            for event in client.drain_events() {
                if let Event::EngineAction(ref action) = event {
                    if index == 0 && ticket.matches(action) {
                        assert!(action.success, "currency change refused: {}", action.error_msg);
                    }
                }
                assert!(!matches!(event, Event::ParseFailed { .. }), "parse failure: {event:?}");
            }
        }
        ready.iter().all(|value| *value) && [a, b].into_iter().all(|client| client.snapshot().is_some_and(|s|
            s.settings().client_settings.is_some() && s.settings().shared_config.is_some()))
    });
    for (index, client) in [a, b].into_iter().enumerate() {
        assert!(client.snapshot_revision().unwrap() > revisions[index]);
        let snapshot = client.snapshot().unwrap();
        assert_eq!(snapshot.server_info().base_currency_code, Some(currency));
        assert!(snapshot.settings().client_settings.as_ref().unwrap().emu_mode);
        assert!(snapshot.settings().shared_config.is_some());
        assert!(snapshot.markets().indexes_synchronized());
        assert!(snapshot.markets().get(&format!("BTC{}", currency.name())).is_some());
        assert!(client.active_subscriptions().orderbooks.is_empty());
        assert!(client.active_subscriptions().live_candles.is_empty());
    }
}

#[test]
#[ignore = "isolated N11 spot emulator required; changes USDT/USDC and restores USDT"]
fn fire_test_spot_currency_switch() {
    let _guard = firetest_live_test_lock();
    let cfg = FireConfig::load_required();
    assert!(cfg.allow_mutation && cfg.order_mode == FireOrderMode::Emulator);
    let _loss = ErrEmuGuard::set(0);
    let keys = parse_key_info(&cfg.key_b64).unwrap().keys;
    let a = connect(&cfg, keys, MarketHistorySizing::default());
    let b = connect(&cfg, keys, MarketHistorySizing::Compact);
    a.streams().subscribe_orderbook("BTCUSDT").unwrap();
    b.streams().subscribe_orderbook("BTCUSDT").unwrap();
    a.streams().subscribe_trades_for(TradesStreamMode::TradesOnly, ["BTCUSDT"]).unwrap();
    wait("initial retained history", || a.snapshot().is_some_and(|s| s.market_history_readers("BTCUSDT").is_some()));
    let original = a.snapshot().unwrap();
    assert_eq!(original.server_info().base_currency_code, Some(BaseCurrency::USDT));
    assert!(original.server_info().spot_currencies.as_ref().unwrap().contains(&BaseCurrency::USDC));
    assert!(original.settings().client_settings.as_ref().unwrap().emu_mode);
    let bot_id = original.server_info().bot_id;
    let selected = original.markets().get("BTCUSDT").unwrap();
    wait("spot price", || selected.price().ask > 0.0);
    let stale = NewOrderParams::for_market(&selected, OrderSide::Long, selected.price().ask * 0.5, 100.0);
    let mut owned_order = None;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let ticket = a.settings().set_spot_currency(BaseCurrency::USDT).unwrap();
        assert!(wait_action(&a, ticket).success, "same currency is a no-op");
        switch(&a, &b, BaseCurrency::USDC);
        for client in [&a, &b] {
            let snapshot = client.snapshot().unwrap();
            assert_eq!(snapshot.server_info().bot_id, bot_id);
            assert!(snapshot.markets().get("BTCUSDT").is_none_or(|market| !market.with(|m| m.is_btc_market)));
            assert!(snapshot.market_history_readers("BTCUSDT").is_none());
        }
        let late = connect(&cfg, keys, MarketHistorySizing::Compact);
        assert_eq!(late.snapshot().unwrap().server_info().base_currency_code, Some(BaseCurrency::USDC));
        assert_eq!(late.snapshot().unwrap().server_info().bot_id, bot_id);
        a.trade().new_order(stale).unwrap();
        a.trade().new_order(NewOrderParams::new("BTCUSDT", OrderSide::Long, selected.price().ask * 0.5, 100.0)).unwrap();
        // Observe a subsequent request on the same FIFO, proving the stale trade was processed.
        let ticket = a.settings().set_spot_currency(BaseCurrency::USDC).unwrap();
        assert!(wait_action(&a, ticket).success);
        assert!(a.snapshot().unwrap().orders().iter().all(|order| order.job_is_done));
        late.disconnect().unwrap();
        switch(&a, &b, BaseCurrency::USDT);
        let before: HashSet<_> = a.snapshot().unwrap().orders().iter().map(|order| order.uid).collect();
        let selected = a.snapshot().unwrap().markets().get("BTCUSDT").unwrap();
        wait("restored spot price", || selected.price().ask > 0.0);
        a.trade().new_order(NewOrderParams::for_market(&selected, OrderSide::Long, selected.price().ask * 0.5, 100.0)).unwrap();
        wait("own virtual BUY", || {
            owned_order = a.snapshot().and_then(|s| s.orders().iter()
                .find(|order| !before.contains(&order.uid) && order.market_name == "BTCUSDT" && order.status == OrderWorkerStatus::BuySet)
                .map(|order| { assert!(order.emulator_mode); order.uid }));
            owned_order.is_some()
        });
        let ticket = a.settings().set_spot_currency(BaseCurrency::USDC).unwrap();
        let refusal = wait_action(&a, ticket);
        assert!(!refusal.success && !refusal.error_msg.is_empty(), "active order must prevent switching");
        assert_eq!(a.snapshot().unwrap().server_info().base_currency_code, Some(BaseCurrency::USDT));
        let uid = owned_order.unwrap();
        a.orders().cancel(uid).unwrap();
        wait("own BUY cancelled", || a.snapshot().is_some_and(|s| s.orders().get(uid)
            .is_none_or(|order| order.job_is_done)));
        owned_order = None;
        println!("OK: same-core USDT/USDC switch, active-order refusal, two restored clients, late client and stale-chart rejection");
    }));
    if let Some(uid) = owned_order { a.orders().cancel(uid).unwrap(); }
    if a.snapshot().is_some_and(|s| s.server_info().base_currency_code == Some(BaseCurrency::USDC)) {
        switch(&a, &b, BaseCurrency::USDT);
    }
    a.disconnect().unwrap();
    b.disconnect().unwrap();
    if let Err(error) = result { std::panic::resume_unwind(error); }
}

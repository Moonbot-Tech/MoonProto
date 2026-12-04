use super::*;

pub(super) fn seed_market(dispatcher: &mut crate::events::EventDispatcher, name: &str) {
    let mut market = crate::state::markets::mk_market(name, 0);
    market.is_btc_market = true;
    dispatcher.markets.apply_markets_list(crate::commands::market::MarketsListResponse {
        markets: vec![market], corr_markets: vec![],
    });
}

#[test]
fn market_generation_discards_queued_actions_and_preserves_stop() {
    let (sender, receiver) = runtime_channel();
    sender.send(RuntimeCommand::TradeAction(RuntimeTradeCommandKind::CancelAllBuys)).unwrap();
    let (reply, result) = mpsc::channel();
    sender.send(RuntimeCommand::StopLoss { uid: 7, price: 12.0, reply }).unwrap();
    receiver.discard_previous_market();
    assert!(matches!(receiver.try_recv(), Err(mpsc::TryRecvError::Empty)));
    assert!(matches!(result.try_recv().unwrap().outcome, crate::StopLossOutcome::Rejected(_)));
    // Actions created while fresh Init runs must not fire at its Ready boundary either.
    sender.send(RuntimeCommand::TradeAction(RuntimeTradeCommandKind::CancelAllBuys)).unwrap();
    sender.send(RuntimeCommand::Stop).unwrap();
    receiver.discard_previous_market();
    assert!(matches!(receiver.try_recv().unwrap(), RuntimeCommand::Stop));
    sender.send(RuntimeCommand::BalanceRefresh).unwrap();
    assert!(matches!(receiver.try_recv().unwrap(), RuntimeCommand::BalanceRefresh));
}

#[test]
fn stale_chart_cannot_trade_after_a_market_change_even_when_the_name_is_reused() {
    let mut client = ready_client();
    let mut old = crate::events::EventDispatcher::new();
    seed_market(&mut old, "BTCUSDT");
    let selected = old.markets.get("BTCUSDT").unwrap();
    let params = NewOrderParams::for_market(&selected, OrderSide::Long, 10.0, 20.0);
    let mut current = crate::events::EventDispatcher::new();
    seed_market(&mut current, "BTCUSDC");
    for params in [params.clone(), NewOrderParams::new("BTCUSDT", OrderSide::Long, 10.0, 20.0)] {
        handle_trade_action(&mut client, &mut current, RuntimeTradeCommandKind::NewOrder { params, request_uid: 1 }).unwrap();
        assert!(client.take_send_queues_for_test().1.is_empty());
    }
    let mut same_name = crate::events::EventDispatcher::new();
    seed_market(&mut same_name, "BTCUSDT");
    handle_trade_action(&mut client, &mut same_name, RuntimeTradeCommandKind::NewOrder { params, request_uid: 2 }).unwrap();
    assert!(client.take_send_queues_for_test().1.is_empty());
    let fresh = NewOrderParams::for_market(&same_name.markets.get("BTCUSDT").unwrap(), OrderSide::Long, 10.0, 20.0);
    handle_trade_action(&mut client, &mut same_name, RuntimeTradeCommandKind::NewOrder { params: fresh, request_uid: 3 }).unwrap();
    assert_eq!(client.take_send_queues_for_test().1.len(), 1);
    let mut reference = crate::events::EventDispatcher::new();
    reference.markets.apply_markets_list(crate::commands::market::MarketsListResponse {
        markets: vec![crate::state::markets::mk_market("BTCUSDT", 0)], corr_markets: vec![],
    });
    // A currency-conversion market can remain in the new core catalogue without being tradable there.
    handle_trade_action(&mut client, &mut reference, RuntimeTradeCommandKind::NewOrder {
        params: NewOrderParams::new("BTCUSDT", OrderSide::Long, 10.0, 20.0), request_uid: 4,
    }).unwrap();
    assert!(client.take_send_queues_for_test().1.is_empty());
}

#[test]
fn same_route_reconnect_resumes_but_new_currency_keeps_the_domain_closed() {
    for currency in [BaseCurrency::USDT, BaseCurrency::USDC] {
        let mut client = identity_client();
        client.peer_app_token = 2;
        client.set_domain_ready(false);
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut pending = RuntimePending::default();
        poll_server_info(&mut client, &mut pending, &mut dispatcher);
        let uid = pending.server_info.as_ref().unwrap().request_uid;
        client.take_send_queues_for_test();
        let mut response = identity_response(uid, true);
        if currency == BaseCurrency::USDC {
            let offset = response.data.windows(4).position(|bytes| bytes == b"USDT").unwrap();
            response.data[offset..offset + 4].copy_from_slice(b"USDC");
            response.data[offset + 4] = currency.to_byte();
        }
        client.pending_api.api_pending.dispatch(response);
        assert_eq!(poll_server_info(&mut client, &mut pending, &mut dispatcher), currency == BaseCurrency::USDC);
        assert!(!client.is_domain_ready());
        if currency == BaseCurrency::USDT { finish_identity_auth(&mut client, &mut pending, &mut dispatcher, 202); }
        assert_eq!(pending.previous_market.is_some(), currency == BaseCurrency::USDC);
        assert_eq!(client.is_domain_ready(), currency == BaseCurrency::USDT);
        if currency == BaseCurrency::USDC {
            let (sliced, high, low) = client.take_send_queues_for_test();
            assert!(sliced.is_empty() && high.is_empty() && low.is_empty());
        }
    }
}

#[test]
fn spot_change_sends_one_encrypted_request_and_leaves_current_eligibility_to_the_core() {
    for supported in [false, true] {
        let mut client = ready_client();
        let mut info = client.server_info().clone();
        info.spot_currencies = supported.then_some(vec![BaseCurrency::USDC]);
        client.set_server_info(info);
        let mut dispatcher = crate::events::EventDispatcher::new();
        let kind = crate::EngineActionKind::SetSpotCurrency { currency: BaseCurrency::USDC };
        let payload = crate::commands::engine_request::set_spot_currency(BaseCurrency::USDC);
        assert_eq!(&payload[..3], &[2, 4, 0]);
        assert_eq!(&payload[11..], &[42, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 8]);
        let ticket = EngineActionTicket { kind: kind.clone(), request_uid: engine_request_uid(&payload),
            method: EngineMethod::SetSpotCurrency };
        let mut pending = RuntimePending::default();
        handle_command(&mut client, &mut dispatcher, RuntimeCommand::EngineAction { kind, ticket, payload }, &mut pending);
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(high.is_empty() && low.is_empty());
        // The core's current eligibility can differ from the cached BaseCheck choices.
        assert_eq!(sliced.len(), 1);
        assert!(sliced[0].encrypted);
        assert_eq!(pending.engine_actions.len(), 1);
    }
}

#[test]
fn finishing_old_init_cannot_reopen_trading_before_new_identity_is_known() {
    let mut client = identity_client();
    client.peer_app_token = 2;
    client.set_domain_ready(true);
    assert!(!client.domain_ready_for_typed_send());
    assert!(!client.send_order_command_payload(OrderCommandPayload::CancelAllBuys));
    assert!(client.take_send_queues_for_test().1.is_empty());
}

#[test]
fn market_identity_includes_prediction_mode_but_ignores_name_and_build_changes() {
    let original = ServerInfo { exchange_code: Some(ExchangeCode::Hyper),
        base_currency_code: Some(BaseCurrency::USDC), ..Default::default() };
    let mut changed = original.clone();
    changed.server_name = Some("Renamed".into());
    changed.version_suffix = Some("N12".into());
    assert!(original.same_market(&changed));
    changed.exchange_type_mask = Some(crate::ExchangeTypeMask::SPOT | crate::ExchangeTypeMask::PREDICT);
    assert!(!original.same_market(&changed));
    changed.exchange_type_mask = None;
    changed.dex_name = Some("xyz".into());
    assert!(!original.same_market(&changed));
}

#[test]
fn stop_receipt_matches_the_delphi_windows_and_linux_fixture() {
    fn hex(value: &str) -> Vec<u8> {
        value.as_bytes().chunks_exact(2).map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap()).collect()
    }
    let request = hex("2F04001100000000000000162A000000000000000000000000C05740");
    assert_eq!(crate::commands::trade::build_order_command(17, OrderCommandPayload::StopLoss { order_id: 42, price: 95.0 }), request);
    let raw = hex("3C040011000000000000002A000000000000000101010000000000805840000000000000C03F0100000000000000F83F0000000000000000010000000000C0594000");
    let previous = match TradeCommand::parse(&raw).unwrap() {
        TradeCommand::StopLossResult { action_id: 17, order_id: 42, previous: Some(previous) } => previous,
        other => panic!("unexpected receipt {other:?}"),
    };
    assert_eq!(previous, StopSettings::disabled().with_stop_loss_fixed(98.0, 0.125)
        .with_trailing_percent(1.5, 0.0).with_take_profit_price(103.0));
    for len in 0..raw.len() { assert!(TradeCommand::parse(&raw[..len]).is_none(), "truncated receipt length {len}"); }
    let mut rejected = raw[..20].to_vec();
    rejected[19] = 0;
    assert!(matches!(TradeCommand::parse(&rejected), Some(TradeCommand::StopLossResult { previous: None, .. })));
    rejected[19] = 2;
    assert!(TradeCommand::parse(&rejected).is_none());
}

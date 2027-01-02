use super::*;
use crate::client::{Client, SendItem, SendPriority};
use crate::commands::balance::parse_balance_digest;
use crate::state::balances::balance_hash_mix;
use crate::state::AccountTotals;

// Keep the balance-only scenarios compatible with old cores, without the optional session tail.
fn build_balance_digest(uid: u64, epoch: u16, digest: u64) -> Vec<u8> {
    let mut packet = crate::commands::balance::build_balance_digest(uid, epoch, digest);
    packet.truncate(21);
    packet
}

fn balance_rows(cmd: u8, epoch: u16, rows: &[(&str, u64, f64)]) -> Vec<u8> {
    let mut payload = balance_payload_with_items(cmd, epoch as u64, epoch, &[]);
    payload.truncate(payload.len() - 4);
    payload.extend_from_slice(&(rows.len() as i32).to_le_bytes());
    for (name, hash, profit) in rows {
        write_string(&mut payload, name);
        payload.extend_from_slice(&hash.to_le_bytes());
        payload.extend_from_slice(&(1u32 << 16).to_le_bytes());
        payload.extend_from_slice(&profit.to_le_bytes());
    }
    payload
}

fn receive(
    d: &mut EventDispatcher,
    client: &Client,
    payload: &[u8],
) -> (Vec<Event>, Vec<SendItem>) {
    let mut events = Vec::new();
    let mut actions = Vec::new();
    dispatch_active_packet_for_test(
        d,
        Command::Balance,
        payload,
        1000,
        &mut events,
        client,
        &mut actions,
    );
    apply_active_actions_for_test(client, &mut actions);
    (events, drain_client_send_items(client))
}

fn digest(d: &EventDispatcher) -> u64 {
    d.markets.balance_digest(d.balances.global.balance_hash())
}

#[test]
fn balance_digest_repairs_dropped_update_for_one_client_without_exchange_request() {
    let mut a = Client::new(dummy_client_cfg());
    let mut b = Client::new(dummy_client_cfg());
    a.testing_set_domain_ready(true);
    b.testing_set_domain_ready(true);
    let mut da = EventDispatcher::new();
    let mut db = EventDispatcher::new();
    for d in [&mut da, &mut db] {
        seed_event_markets(d, &["BTCUSDT", "ETHUSDT"]);
    }
    let initial = balance_rows(3, 10, &[("BTCUSDT", 77, -42.4)]);
    receive(&mut da, &a, &initial);
    receive(&mut db, &b, &initial);
    assert_eq!(
        da.markets
            .get("BTCUSDT")
            .unwrap()
            .balance_position()
            .total_profit(),
        -42.4
    );
    assert_eq!(
        da.markets
            .get("BTCUSDT")
            .unwrap()
            .balance_position()
            .pos_size,
        0.0
    );

    // B misses the ETH update. A has exactly the server's current rows.
    let update = balance_rows(4, 11, &[("ETHUSDT", 123, 12.5)]);
    let before = da.snapshot();
    let confirmed = before.balances().last_confirmed_at.unwrap();
    receive(&mut da, &a, &update);
    assert_eq!(da.snapshot().balances().last_confirmed_at, Some(confirmed));
    let server_digest = digest(&da);
    let old_digest = digest(&db);
    assert_ne!(old_digest, server_digest);
    let packet = build_balance_digest(100, 12, server_digest);
    let (events, sent) = receive(&mut da, &a, &packet);
    assert!(events.is_empty());
    assert!(sent.is_empty(), "matching state must not request Full");

    let last_good = db.snapshot().balances().last_confirmed_at.unwrap();
    let (events, sent) = receive(&mut db, &b, &packet);
    let pending = db.snapshot();
    assert!(pending.balances().repair_pending);
    assert_eq!(pending.balances().last_confirmed_at, Some(last_good));
    assert!(!da.snapshot().balances().repair_pending);
    assert!(events.is_empty(), "repair is internal, not a UI event");
    assert_eq!(sent.len(), 1);
    let request = &sent[0];
    assert_eq!(request.cmd, Command::Balance.to_byte());
    assert_eq!(
        request.data[0], 8,
        "repair must not be manual refresh or Engine API"
    );
    assert_eq!(request.priority, SendPriority::High);
    assert!(request.encrypted);
    assert_eq!(request.max_retries, 3);
    assert!(request.u_key.is_none());
    assert_eq!(parse_balance_digest(&request.data[11..]), (0, old_digest, Some(0), AccountTotals::Unknown));
    assert!(
        receive(&mut db, &b, &packet).1.is_empty(),
        "duplicate digest"
    );

    // A missing repair response is retried by the next server digest, no new timer.
    let next = build_balance_digest(101, 20, server_digest);
    assert_eq!(receive(&mut db, &b, &next).1.len(), 1);
    let repaired = balance_rows(3, 21, &[("BTCUSDT", 77, -42.4), ("ETHUSDT", 123, 12.5)]);
    let repair_started = std::time::Instant::now();
    let (events, sent) = receive(&mut db, &b, &repaired);
    assert!(db.snapshot().balances().last_confirmed_at.unwrap() >= repair_started);
    assert!(!db.snapshot().balances().repair_pending);
    assert!(pending.balances().repair_pending, "an older snapshot stays immutable");
    assert!(matches!(
        events.as_slice(),
        [Event::Balance(BalanceEvent::SnapshotApplied {
            count: 2,
            ..
        })]
    ));
    assert!(sent.is_empty());
    assert_eq!(digest(&db), server_digest);
    assert_eq!(
        db.markets
            .get("ETHUSDT")
            .unwrap()
            .balance_position()
            .total_profit(),
        12.5
    );
    assert!(
        receive(&mut db, &b, &build_balance_digest(102, 22, server_digest))
            .1
            .is_empty()
    );
}

#[test]
fn balance_digest_uses_server_order_and_keeps_unknown_slots() {
    let mut client = Client::new(dummy_client_cfg());
    client.testing_set_domain_ready(true);
    let mut d = EventDispatcher::new();
    seed_event_markets(&mut d, &["ETHUSDT", "BTCUSDT"]);
    receive(
        &mut d,
        &client,
        &balance_rows(3, 10, &[("ETHUSDT", 123, 0.5), ("BTCUSDT", 77, 1.0)]),
    );
    d.markets
        .apply_markets_indexes(vec!["BTCUSDT".into(), "UNKNOWN".into(), "ETHUSDT".into()]);
    let expected = [77, 0, 123]
        .into_iter()
        .fold(d.balances.global.balance_hash(), balance_hash_mix);
    assert_eq!(expected, 0x3ff1_3a94_7fa7_ca9d);
    assert_eq!(digest(&d), expected);
    assert_ne!(
        expected,
        [123, 77]
            .into_iter()
            .fold(d.balances.global.balance_hash(), balance_hash_mix)
    );
}

#[test]
fn balance_digest_default_transition_and_omitted_full_row_converge() {
    let mut client = Client::new(dummy_client_cfg());
    client.testing_set_domain_ready(true);
    let mut d = EventDispatcher::new();
    seed_event_markets(&mut d, &["BTCUSDT"]);
    receive(
        &mut d,
        &client,
        &balance_rows(3, 10, &[("BTCUSDT", 77, -42.4)]),
    );
    receive(
        &mut d,
        &client,
        &balance_rows(4, 11, &[("BTCUSDT", 0, 0.0)]),
    );
    let default_digest = digest(&d);
    assert_eq!(
        d.markets
            .get("BTCUSDT")
            .unwrap()
            .balance_position()
            .total_profit(),
        0.0
    );
    assert!(receive(
        &mut d,
        &client,
        &build_balance_digest(100, 12, default_digest)
    )
    .1
    .is_empty());

    receive(
        &mut d,
        &client,
        &balance_rows(4, 13, &[("BTCUSDT", 77, -42.4)]),
    );
    receive(&mut d, &client, &balance_rows(3, 14, &[]));
    assert_eq!(digest(&d), default_digest);
    assert_eq!(
        d.markets.get("BTCUSDT").unwrap().with(|m| m.balance_hash),
        0
    );
    assert!(receive(
        &mut d,
        &client,
        &build_balance_digest(101, 15, default_digest)
    )
    .1
    .is_empty());
}

#[test]
fn balance_digest_gates_stale_epochs_but_full_recovers_after_restart() {
    let mut client = Client::new(dummy_client_cfg());
    client.testing_set_domain_ready(true);
    let mut d = EventDispatcher::new();
    seed_event_markets(&mut d, &["BTCUSDT"]);
    receive(
        &mut d,
        &client,
        &balance_rows(3, 100, &[("BTCUSDT", 77, -42.4)]),
    );
    for epoch in [99, 100] {
        assert!(
            receive(&mut d, &client, &build_balance_digest(200, epoch, 999))
                .1
                .is_empty()
        );
        assert_eq!(d.balances.last_epoch, 100);
    }
    let matching = digest(&d);
    assert!(
        receive(&mut d, &client, &build_balance_digest(201, 102, matching))
            .1
            .is_empty()
    );
    receive(
        &mut d,
        &client,
        &balance_rows(4, 101, &[("BTCUSDT", 123, 5.0)]),
    );
    assert_eq!(
        d.balances.last_epoch, 102,
        "late increment must not rewind digest watermark"
    );
    assert!(
        receive(&mut d, &client, &build_balance_digest(202, 101, matching))
            .1
            .is_empty()
    );

    receive(&mut d, &client, &balance_rows(3, 1, &[]));
    assert_eq!(
        d.balances.last_epoch, 1,
        "Full resets the old process epoch"
    );
    let matching = digest(&d);
    assert!(
        receive(&mut d, &client, &build_balance_digest(203, 2, matching))
            .1
            .is_empty()
    );

    receive(&mut d, &client, &balance_rows(3, u16::MAX, &[]));
    assert!(
        receive(&mut d, &client, &build_balance_digest(204, 0, matching))
            .1
            .is_empty()
    );
    assert_eq!(d.balances.last_epoch, 0);
}

#[test]
fn balance_digest_respects_init_and_command_version_gates() {
    let mut client = Client::new(dummy_client_cfg());
    let mut d = EventDispatcher::new();
    let packet = build_balance_digest(1, 10, 999);
    assert!(receive(&mut d, &client, &packet).1.is_empty());
    assert_eq!(d.balances.last_epoch, 0);
    client.testing_set_domain_ready(true);
    let mut future = packet.clone();
    future[1..3].copy_from_slice(&(CURRENT_PROTO_CMD_VER + 1).to_le_bytes());
    assert!(receive(&mut d, &client, &future).1.is_empty());
    assert_eq!(d.balances.last_epoch, 0);
    assert_eq!(receive(&mut d, &client, &packet).1.len(), 1);
}

fn append_shared_usd(packet: &mut Vec<u8>, available: f64, wallet: f64) {
    packet.push(2);
    packet.extend_from_slice(&available.to_le_bytes());
    packet.extend_from_slice(&wallet.to_le_bytes());
}

#[test]
fn wallet_scope_follows_global_balances_even_when_no_markets_change() {
    let mut client = Client::new(dummy_client_cfg());
    client.testing_set_domain_ready(true);
    let mut d = EventDispatcher::new();
    seed_event_markets(&mut d, &["BTCUSDT"]);
    let mut full = balance_rows(3, 1, &[("BTCUSDT", 77, 12.5)]);
    append_shared_usd(&mut full, 8., 10.);
    receive(&mut d, &client, &full);
    let first = d.snapshot();
    let shared = AccountTotals::SharedUsd { available_usd: 8., wallet_usd: 10. };
    assert_eq!(first.balances().account_totals, shared);
    assert_eq!(first.balances().global().btc_balance_total, 1.);
    assert_eq!(first.balances().global().btc_balance_full, 0.);

    let mut markets_only = balance_rows(4, 2, &[("BTCUSDT", 88, 1.)]);
    markets_only.push(1); // A market-only update cannot change the account scope.
    receive(&mut d, &client, &markets_only);
    assert_eq!(d.snapshot().balances().account_totals, shared);

    let mut update = balance_rows(4, 3, &[]);
    update[13] = 1;
    update.truncate(14);
    for value in [8.0_f64, 0., 6., 0.25] {
        update.extend_from_slice(&value.to_le_bytes());
    }
    update.extend_from_slice(&0i32.to_le_bytes());
    assert_eq!(update.len(), 50);
    let mut zero = update.clone();
    append_shared_usd(&mut zero, -1., 0.);
    let (events, _) = receive(&mut d, &client, &zero);
    assert!(matches!(events.as_slice(), [Event::Balance(BalanceEvent::IncrementalApplied {
        count: 0, global_changed: true, ..
    })]));
    let state = d.snapshot();
    assert_eq!(state.balances().account_totals, AccountTotals::SharedUsd { available_usd: -1., wallet_usd: 0. });
    assert_eq!(state.balances().global().btc_balance_full, 6.);
    assert_eq!(first.balances().account_totals, shared);

    let mut single = balance_rows(3, 4, &[]);
    assert_eq!(single.len(), 49);
    single.push(1);
    receive(&mut d, &client, &single);
    assert_eq!(d.snapshot().balances().account_totals, AccountTotals::Currency);
    update[11..13].copy_from_slice(&5u16.to_le_bytes());
    receive(&mut d, &client, &update);
    assert_eq!(d.snapshot().balances().account_totals, AccountTotals::Unknown);
}

#[test]
fn missing_wallet_only_change_requests_full_even_when_trading_digest_matches() {
    let mut client = Client::new(dummy_client_cfg());
    client.testing_set_domain_ready(true);
    let mut d = EventDispatcher::new();
    let mut full = balance_rows(3, 10, &[]);
    append_shared_usd(&mut full, 8., 10.);
    receive(&mut d, &client, &full);
    let trading = digest(&d);
    let mut check = crate::commands::balance::build_balance_digest(1, 12, trading);
    append_shared_usd(&mut check, 8., 11.);
    let (events, sent) = receive(&mut d, &client, &check);
    assert!(events.is_empty());
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].data[0], 8);
    assert_eq!(sent[0].data.len(), 23);
    assert_eq!(d.balances.account_totals, AccountTotals::SharedUsd { available_usd: 8., wallet_usd: 10. });
    assert!(d.snapshot().balances().repair_pending, "a wallet-only mismatch also needs repair");
    assert!(receive(&mut d, &client, &check).1.is_empty());

    let mut repaired = balance_rows(3, 13, &[]);
    append_shared_usd(&mut repaired, 8., 11.);
    receive(&mut d, &client, &repaired);
    assert_eq!(digest(&d), trading);
    check[11..13].copy_from_slice(&14u16.to_le_bytes());
    assert!(receive(&mut d, &client, &check).1.is_empty());
    assert_eq!(d.balances.account_totals, AccountTotals::SharedUsd { available_usd: 8., wallet_usd: 11. });
    assert_eq!(receive(&mut d, &client, &build_balance_digest(2, 15, trading)).1.len(), 1);
    receive(&mut d, &client, &balance_rows(3, 1, &[]));
    assert_eq!(d.balances.account_totals, AccountTotals::Unknown);
}

#[test]
fn new_session_or_core_drops_confirmation_before_applying_its_first_packet() {
    let mut client = Client::new(dummy_client_cfg());
    client.testing_set_domain_ready(true);
    let mut d = EventDispatcher::new();
    for (session, core) in [(1, 1), (2, 1), (2, 2)] {
        client.testing_set_server_token(session);
        client.testing_set_peer_app_tokens(core, core);
        receive(&mut d, &client, &balance_rows(4, 1, &[]));
        assert!(d.balances.last_confirmed_at.is_none());
        assert!(!d.balances.repair_pending);
        receive(&mut d, &client, &balance_rows(3, 2, &[]));
        assert!(d.balances.last_confirmed_at.is_some());
        let mismatch = digest(&d) ^ 1;
        receive(&mut d, &client, &build_balance_digest(3, 3, mismatch));
        assert!(d.balances.repair_pending);
    }
}

#[test]
fn only_a_fresh_agreement_can_clear_a_mismatch_without_a_full_snapshot() {
    let mut client = Client::new(dummy_client_cfg());
    client.testing_set_domain_ready(true);
    let mut d = EventDispatcher::new();
    seed_event_markets(&mut d, &["BTCUSDT"]);
    let update = balance_rows(4, 2, &[("BTCUSDT", 77, 3.)]);
    receive(&mut d, &client, &update);
    let expected = digest(&d);
    assert_eq!(d.balances.last_confirmed_at, None);
    receive(&mut d, &client, &build_balance_digest(1, 3, expected ^ 1));
    assert!(d.balances.repair_pending);
    receive(&mut d, &client, &balance_rows(4, 4, &[]));
    receive(&mut d, &client, &session_profit_payload(2, 5, &[]));
    receive(&mut d, &client, &build_balance_digest(3, 3, expected));
    assert!(d.balances.repair_pending);
    assert_eq!(d.balances.last_confirmed_at, None);
    receive(&mut d, &client, &build_balance_digest(4, 5, expected));
    assert!(!d.balances.repair_pending);
    assert!(d.balances.last_confirmed_at.is_some());
}

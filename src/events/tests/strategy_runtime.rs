use super::*;
use crate::commands::engine_api::{parse_startup_state, startup_state_fixture};
use crate::commands::strat::{build_checked_echo, build_checked_sync, StratCheckedItem};

fn runtime_packet(revision: u64, ids: &[u64]) -> Vec<u8> {
    let mut data = vec![10, 4, 0];
    data.extend_from_slice(&0u64.to_le_bytes());
    data.push(u8::from(!ids.is_empty()));
    data.extend_from_slice(&revision.to_le_bytes());
    data.extend_from_slice(&(ids.len() as u32).to_le_bytes());
    for id in ids {
        data.extend_from_slice(&id.to_le_bytes());
    }
    data
}

fn apply_startup(dispatcher: &mut EventDispatcher, revision: u64, ids: &[u64]) {
    let mut data = startup_state_fixture();
    data.truncate(data.len() - 16); // Replace the final length-prefixed strategy record.
    let packet = runtime_packet(revision, ids);
    data.extend_from_slice(&(packet.len() as u32).to_le_bytes());
    data.extend_from_slice(&packet);
    dispatcher.apply_startup_state(parse_startup_state(&data).unwrap());
}

#[test]
fn start_stop_receipts_identify_the_click_without_changing_the_running_set() {
    let desc = crate::commands::registry::find_descriptor(Command::Strat, 13).unwrap();
    assert_eq!(desc.max_retries, 6);
    assert_eq!(desc.priority, crate::commands::registry::CommandPriority::High);
    let mut dispatcher = EventDispatcher::new();
    let _ = dispatcher.dispatch(Command::Strat, &runtime_packet(3, &[72]), 0);
    for uid in [99u64, 42, 99] {
        let mut ack = vec![13, 4, 0];
        ack.extend_from_slice(&uid.to_le_bytes());
        assert!(StratCommand::parse(&ack[..10]).is_none());
        let events = dispatcher.dispatch(Command::Strat, &ack, 0);
        assert!(matches!(events.as_slice(), [Event::Strat(crate::state::StratEvent::StartStopAck {
            request_uid
        })] if *request_uid == uid));
        assert_eq!(dispatcher.strats.active_strategy_ids().as_deref(), Some([72].as_slice()));
    }
}

#[test]
fn runtime_membership_orders_startup_and_live_updates_independently_of_checkboxes() {
    let mut dispatcher = EventDispatcher::new();
    dispatcher.strats.upsert(11, 0, "");
    dispatcher.strats.upsert(72, 0, "");
    dispatcher.strats.set_checked(11, true);
    apply_startup(&mut dispatcher, 1, &[11, 72]);
    let unchecked = [StratCheckedItem { strategy_id: 11, checked: false }];
    for packet in [build_checked_sync(1, &unchecked, true), build_checked_echo(2, &unchecked)] {
        let _ = dispatcher.dispatch(Command::Strat, &packet, 0);
        assert_eq!(dispatcher.strats.active_strategy_ids().as_deref(), Some([11, 72].as_slice()));
    }
    assert!(!dispatcher.strats.get(11).unwrap().checked);

    let events = dispatcher.dispatch(Command::Strat, &runtime_packet(2, &[72]), 0);
    assert!(events.iter().any(|event| matches!(event,
        Event::Strat(crate::state::StratEvent::RuntimeState { strategies_running: true }))));
    apply_startup(&mut dispatcher, 1, &[11, 72]);
    assert_eq!(dispatcher.strats.active_strategy_ids().as_deref(), Some([72].as_slice()));
    apply_startup(&mut dispatcher, 3, &[]);
    let _ = dispatcher.dispatch(Command::Strat, &runtime_packet(2, &[72]), 0);
    assert_eq!(dispatcher.strats.active_strategy_ids().as_deref(), Some([].as_slice()));
    assert_eq!(dispatcher.strats.strategies_running(), Some(false));
}

#[test]
fn runtime_membership_resets_on_connection_or_core_change_before_domain_ready() {
    for change_core in [false, true] {
        let mut dispatcher = EventDispatcher::new();
        let mut client = crate::client::Client::new(dummy_client_cfg());
        client.testing_set_server_token(1);
        client.testing_set_peer_app_tokens(10, 10);
        let mut events = Vec::new();
        let mut actions = Vec::new();
        dispatch_active_packet_for_test(&mut dispatcher, Command::Strat, &runtime_packet(99, &[11]),
            0, &mut events, &client, &mut actions);
        assert_eq!(dispatcher.strats.active_strategy_ids().as_deref(), Some([11].as_slice()));
        if change_core {
            client.testing_set_peer_app_tokens(20, 20);
        } else {
            client.testing_set_server_token(2);
        }
        dispatch_active_packet_for_test(&mut dispatcher, Command::from_byte(99), &[],
            0, &mut events, &client, &mut actions);
        assert!(dispatcher.strats.active_strategy_ids().is_none());
        assert!(dispatcher.strats.strategies_running().is_none());
        // A legacy aggregate is valid again; it must not inherit the old membership.
        dispatch_active_packet_for_test(&mut dispatcher, Command::Strat, &runtime_packet(1, &[72])[..12],
            0, &mut events, &client, &mut actions);
        assert_eq!(dispatcher.strats.strategies_running(), Some(true));
        assert!(dispatcher.strats.active_strategy_ids().is_none());
        dispatch_active_packet_for_test(&mut dispatcher, Command::Strat, &runtime_packet(1, &[72]),
            0, &mut events, &client, &mut actions);
        assert_eq!(dispatcher.strats.active_strategy_ids().as_deref(), Some([72].as_slice()));
        assert!(actions.is_empty());
    }
}

#[test]
fn runtime_membership_rejects_incomplete_or_inconsistent_extensions() {
    let packet = runtime_packet(17, &[0xFEDCBA9800000000, u64::MAX]);
    for len in 13..packet.len() {
        assert!(StratCommand::parse(&packet[..len]).is_none(), "accepted {len} bytes");
    }
    for (offset, bytes) in [(12, 0u64.to_le_bytes().to_vec()), (11, vec![0]),
        (20, u32::MAX.to_le_bytes().to_vec())] {
        let mut invalid = packet.clone();
        invalid[offset..offset + bytes.len()].copy_from_slice(&bytes);
        assert!(StratCommand::parse(&invalid).is_none());
    }
    let StratCommand::RuntimeState(state) = StratCommand::parse(&packet).unwrap() else { panic!() };
    assert_eq!(state.active.unwrap().1.as_ref(), &[0xFEDCBA9800000000, u64::MAX]);
}

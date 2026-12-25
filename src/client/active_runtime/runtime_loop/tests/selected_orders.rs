use super::*;
use OrderWorkerStatus as Phase;

#[test]
fn selected_actions_never_follow_a_uid_to_another_leg_or_client() {
    for (selected, current) in [
        (Phase::None, Phase::BuySet),
        (Phase::BuySet, Phase::BuyDone),
        (Phase::BuySet, Phase::SellSet),
        (Phase::BuySet, Phase::BuySet),
    ] {
        let mut client = ready_client();
        let mut d = crate::events::EventDispatcher::new();
        seed_runtime_order(&mut d, 7, selected, 1);
        let held = d.snapshot();
        let order = held.orders().get(7).unwrap();
        let target = crate::OrderTarget::from(order);
        let (tx, rx) = runtime_channel();
        let orders = crate::client::MoonOrders { tx };
        orders.cancel(order).unwrap();
        orders.move_order(target, 123.0).unwrap();
        if selected == current {
            // A new client can see the same UID, phase and revision.
            d = crate::events::EventDispatcher::new();
            seed_runtime_order(&mut d, 7, current, 1);
        } else {
            seed_runtime_order(&mut d, 7, current, 2);
        }
        // The user confirmed the original selection after the update.
        orders.force_cancel(target).unwrap();
        let before = d.snapshot();
        assert_eq!(before.orders().get(7).unwrap().status, current);
        assert_eq!(drain_commands(&mut client, &mut d, &rx, &mut RuntimePending::default()), (false, false));
        let (sliced, high, low) = client.take_send_queues_for_test();
        assert!(sliced.is_empty() && high.is_empty() && low.is_empty());
        assert!(std::ptr::eq(before.orders().get(7).unwrap(), d.orders().get(7).unwrap()));
    }
}

#[test]
fn selected_actions_allow_repricing_and_bare_uids_still_follow_the_active_leg() {
    for (selected, current, opcodes) in [
        (Phase::None, Phase::None, &[0, 9][..]),
        (Phase::BuySet, Phase::BuySet, &[0, 7, 20]),
        (Phase::SellSet, Phase::SellSet, &[1, 8, 21]),
        (Phase::BuySet, Phase::SellSet, &[1, 8, 21]),
    ] {
        let mut client = ready_client();
        let mut d = crate::events::EventDispatcher::new();
        seed_runtime_order(&mut d, 7, selected, 1);
        let target = if selected == current {
            crate::OrderTarget::from(d.orders().get(7).unwrap())
        } else {
            crate::OrderTarget::from(7u64)
        };
        let (tx, rx) = runtime_channel();
        let orders = crate::client::MoonOrders { tx };
        orders.move_order(target, 123.0).unwrap();
        orders.cancel(target).unwrap();
        if current != Phase::None { orders.force_cancel(target).unwrap(); }
        seed_runtime_order(&mut d, 7, current, 2);
        let mut pending = RuntimePending::default();
        for &opcode in opcodes {
            assert!(handle_command(&mut client, &mut d, rx.try_recv().unwrap(), &mut pending));
            let (_, high, _) = client.take_send_queues_for_test();
            assert_eq!(high.len(), 1);
            assert_eq!(high[0].data[11], opcode);
        }
    }
}

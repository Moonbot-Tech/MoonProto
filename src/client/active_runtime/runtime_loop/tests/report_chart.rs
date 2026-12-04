use super::*;

#[test]
fn report_chart_public_handle_dispatches_independent_masks_and_consumes_addressed_pages() {
    let mut client = ready_client();
    client.testing_set_server_token(12);
    let mut dispatcher = crate::events::EventDispatcher::new();
    let (tx, rx) = runtime_channel();
    let reports = MoonReports { tx };
    let first = reports.request_chart(-42, crate::ReportChartSections::TRADES).unwrap();
    let second = reports.request_chart(-42, crate::ReportChartSections::ORDER_LINES).unwrap();
    assert_ne!(first.request_id, second.request_id);
    drain_commands(&mut client, &mut dispatcher, &rx, &mut RuntimePending::default());
    let (sliced, high, low) = client.take_send_queues_for_test();
    assert!(sliced.is_empty() && low.is_empty());
    assert_eq!(high.len(), 2);
    for (item, ticket) in high.iter().zip([&first, &second]) {
        assert!(item.encrypted);
        assert_eq!(item.data, crate::commands::report_chart::build_request(ticket.request_id, -42, ticket.sections));
    }
    let receive = |dispatcher: &mut crate::events::EventDispatcher, uid: u64| {
        let mut page = vec![62, 4, 0];
        page.extend_from_slice(&uid.to_le_bytes());
        page.extend_from_slice(&[0, 0, 1, 0, 1, 0]); // One page, success with no supported sections.
        dispatcher.dispatch_into_active_actions(Command::Order, &page, 1_000, &mut Vec::new(),
            &crate::events::ActiveDispatchContext::from_client(&client), &mut Vec::new());
    };
    receive(&mut dispatcher, second.request_id);
    assert_eq!(second.try_result().unwrap().unwrap().report_uid, -42);
    assert_eq!(first.try_result().unwrap(), None);
    receive(&mut dispatcher, first.request_id);
    assert!(first.try_result().unwrap().is_some());
    assert!(client.take_send_queues_for_test().1.is_empty(), "no implicit retry or subscription");
}

#[test]
fn report_chart_reconnect_and_obsolete_queued_request_finish_the_ticket() {
    let mut client = ready_client();
    client.testing_set_server_token(12);
    let mut dispatcher = crate::events::EventDispatcher::new();
    let ctx = crate::events::ActiveDispatchContext::from_client(&client);
    dispatcher.dispatch_into_active_actions(Command::from_byte(99), &[], 0, &mut Vec::new(), &ctx, &mut Vec::new());
    let (tx, rx) = runtime_channel();
    let reports = MoonReports { tx };
    let pending = reports.request_chart(1, crate::ReportChartSections::ALL).unwrap();
    drain_commands(&mut client, &mut dispatcher, &rx, &mut RuntimePending::default());
    client.testing_set_server_token(13);
    let ctx = crate::events::ActiveDispatchContext::from_client(&client);
    dispatcher.dispatch_into_active_actions(Command::from_byte(99), &[], 0, &mut Vec::new(), &ctx, &mut Vec::new());
    assert_eq!(pending.try_result(), Err(crate::ReportChartError::Interrupted));
    let obsolete = reports.request_chart(1, crate::ReportChartSections::ALL).unwrap();
    rx.discard_previous_market();
    assert!(rx.try_recv().is_err());
    assert_eq!(obsolete.try_result(), Err(crate::ReportChartError::Interrupted));
}

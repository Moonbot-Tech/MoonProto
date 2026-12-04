use super::*;

#[test]
fn application_identity_follows_core_settings_on_startup_and_recovery() {
    for (id, comment) in [(0xD7A7_23C1_AFD0_6DD0, "Official MoonTerminal"), (0x47C0_6E4A_941D_73B4, "MoonStation / Δ")] {
        let mut client = crate::client::Client::new(dummy_client_cfg().with_application(id, comment));
        let mut d = EventDispatcher::new();
        let settings = crate::commands::ui::build_client_settings(&ClientSettingsCommand::default());
        let mut events = Vec::new();
        let mut actions = Vec::new();
        dispatch_active_packet_for_test(&mut d, Command::UI, &settings, 1000, &mut events, &client, &mut actions);
        assert!(actions.is_empty(), "application metadata has no pre-init exception");
        assert!(drain_client_send_items(&client).is_empty());

        client.testing_set_domain_ready(true);
        for (index, session) in [1, 2, 2].into_iter().enumerate() {
            client.testing_set_server_token(session);
            events.clear();
            dispatch_active_packet_for_test(&mut d, Command::UI, &settings, 2000, &mut events, &client, &mut actions);
            assert!(matches!(events.last(), Some(Event::Settings(SettingsEvent::ClientSettingsUpdated))));
            assert_eq!(events.len(), if index == 1 { 2 } else { 1 });
            if index == 1 { assert!(matches!(events[0], Event::Settings(SettingsEvent::SessionReset))); }
            apply_active_actions_for_test(&client, &mut actions);
            let (sliced, high, low) = client.take_send_queues_for_test();
            assert!(high.is_empty() && low.is_empty());
            assert_eq!(sliced.len(), 1);
            assert_eq!(sliced[0].cmd, Command::UI.to_byte());
            assert_eq!(sliced[0].data[0], 69);
            assert!(sliced[0].encrypted);
            assert_eq!(sliced[0].max_retries, 10);
            let expected = crate::commands::ui::build_client_application(0, id, comment);
            assert_eq!(&sliced[0].data[11..], &expected[11..]);
        }
        events.clear();
        dispatch_active_packet_for_test(&mut d, Command::UI, &settings[..12], 3000, &mut events, &client, &mut actions);
        assert!(actions.is_empty(), "a malformed settings message must not trigger a reply");
        assert!(drain_client_send_items(&client).is_empty());
    }
}

#[test]
fn restart_receipts_keep_the_request_uid_and_are_available_before_init() {
    for error in ["", "This core is not running as its service"] {
        let mut payload = crate::commands::ui::build_core_restart(42);
        payload.truncate(11);
        payload.push(1);
        write_string(&mut payload, error);
        let mut d = EventDispatcher::new();
        let client = crate::client::Client::new(dummy_client_cfg());
        let mut out = Vec::new();
        dispatch_active_packet_for_test(&mut d, Command::UI, &payload, 1000, &mut out, &client, &mut Vec::new());
        assert!(matches!(&out[..], [Event::Settings(crate::state::SettingsEvent::CoreRestartResult { request_uid: 42, error: actual })]
            if actual == error));
        d.queue_events(out);
        assert_eq!(d.startup_linux_events(0).count(), 1);
    }
}

#[test]
fn application_payload_matches_delphi_fixture() {
    let id = 0xEB92_9D0A_1D33_2441;
    let payload = crate::commands::ui::build_client_application(7, id, "Original MoonBot terminal");
    // Serialized by the native CoreRestartContract test.
    let expected = "45040007000000000000004124331D0A9D92EB19004F726967696E616C204D6F6F6E426F74207465726D696E616C";
    assert_eq!(payload, (0..expected.len()).step_by(2)
        .map(|i| u8::from_str_radix(&expected[i..i + 2], 16).unwrap()).collect::<Vec<_>>());
}

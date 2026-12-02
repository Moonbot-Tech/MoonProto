use super::*;
use crate::commands::ui::{build_client_settings, build_shared_config_blob, ClientSettingsCommand};
use crate::events::{ActiveDispatchContext, Event, EventDispatcher};
use crate::state::SettingsEvent;

fn client() -> Client {
    let mut client = Client::new(tests::dummy_cfg());
    client.testing_set_domain_ready(true);
    client.authorized = true;
    client.server_token = 1;
    client
}

fn settings_payload(shared: bool, value: i32) -> Vec<u8> {
    if shared {
        let mut cfg = crate::shared_config::SharedConfig::default();
        cfg.trading.x_sell = value;
        let data = crate::shared_config::serialize_payload(&cfg).unwrap();
        build_shared_config_blob(1, &crate::shared_config::gzip_compress(&data).unwrap())
    } else {
        build_client_settings(&ClientSettingsCommand { x_sell: value, ..Default::default() })
    }
}

fn receive(client: &Client, dispatcher: &mut EventDispatcher, payload: &[u8]) {
    let mut events = Vec::new();
    dispatcher.dispatch_into_active_actions(
        Command::UI, payload, client.now_ms(), &mut events,
        &ActiveDispatchContext::from_client(client), &mut Vec::new(),
    );
    dispatcher.queue_events(events);
}

fn requested(client: &Client) -> Vec<u8> {
    let (sliced, high, low) = client.take_send_queues_for_test();
    assert!(sliced.is_empty() && low.is_empty());
    high.into_iter().map(|item| {
        assert!(item.encrypted);
        assert_eq!(item.cmd, Command::UI.to_byte());
        item.data[0]
    }).collect()
}

#[test]
fn settings_refresh_waits_five_seconds_between_reads_but_not_between_sessions() {
    let refresh = SettingsRefresh { requested_server_token: 1, last_request_ms: 10_000 };
    assert!(!refresh.request_due(1, 14_999));
    assert!(refresh.request_due(1, 15_000));
    assert!(refresh.request_due(1, 5_000), "clock rollback must not stall recovery");
    assert!(refresh.request_due(2, 10_001));
}

#[test]
fn settings_refresh_recovers_both_snapshots_after_a_slow_core_restart_without_app_requests() {
    for first_shared in [false, true] {
        let mut client = client();
        let mut dispatcher = EventDispatcher::new();
        let mut refresh = SettingsRefresh::default();
        receive(&client, &mut dispatcher, &settings_payload(false, 10));
        receive(&client, &mut dispatcher, &settings_payload(true, 10));
        let old = dispatcher.snapshot();
        dispatcher.take_queued_events();

        // The saved snapshots belong to the previous session, even if recovery
        // has not polled their revisions yet. Keep them until new data arrives.
        client.server_token = 2;
        refresh.poll(&client, &dispatcher);
        assert_eq!(requested(&client), [2, 29]);
        refresh.poll(&client, &dispatcher);
        assert!(requested(&client).is_empty());
        for _ in 0..4 {
            // The core rejects these reads while initializing. No application
            // refresh, lifecycle callback or new connection is needed to retry.
            refresh.last_request_ms = client.now_ms() - SETTINGS_RETRY_MS;
            refresh.poll(&client, &dispatcher);
            assert_eq!(requested(&client), [2, 29]);
        }
        assert_eq!(dispatcher.settings.client_settings.as_ref().unwrap().x_sell, 10);

        receive(&client, &mut dispatcher, &settings_payload(first_shared, 20));
        receive(&client, &mut dispatcher, &settings_payload(first_shared, 20));
        let missing = if first_shared { 2 } else { 29 };
        refresh.last_request_ms = client.now_ms() - SETTINGS_RETRY_MS;
        refresh.poll(&client, &dispatcher);
        assert_eq!(requested(&client), [missing], "only the missing snapshot is retried");

        receive(&client, &mut dispatcher, &settings_payload(!first_shared, 20));
        refresh.last_request_ms = client.now_ms() - SETTINGS_RETRY_MS;
        refresh.poll(&client, &dispatcher);
        assert!(requested(&client).is_empty(), "recovery ends after both valid snapshots");
        let snapshot = RwLock::new(None);
        let events = take_queued_events_and_publish_snapshot(&client, &mut dispatcher, &snapshot, false);
        assert!(events.iter().any(|e| matches!(e, Event::Settings(SettingsEvent::ClientSettingsUpdated))));
        assert!(events.iter().any(|e| matches!(e, Event::Settings(SettingsEvent::SharedConfigUpdated))));
        let current = snapshot.read();
        let settings = current.as_ref().unwrap().settings();
        assert_eq!(settings.client_settings.as_ref().unwrap().x_sell, 20);
        assert_eq!(settings.shared_config.as_ref().unwrap().trading.x_sell, 20);
        assert_eq!(old.settings().client_settings.as_ref().unwrap().x_sell, 10);
    }
}

#[test]
fn settings_refresh_ignores_malformed_snapshots_and_does_not_send_while_unauthorized() {
    let mut client = client();
    let mut dispatcher = EventDispatcher::new();
    let mut refresh = SettingsRefresh::default();
    receive(&client, &mut dispatcher, &settings_payload(false, 10)[..12]);
    receive(&client, &mut dispatcher, &build_shared_config_blob(1, b"invalid gzip"));
    assert_eq!(dispatcher.settings.client_settings_server_token, 0);
    assert_eq!(dispatcher.settings.shared_config_server_token, 0);
    client.authorized = false;
    refresh.poll(&client, &dispatcher);
    assert!(requested(&client).is_empty());
    client.authorized = true;
    client.server_token = 0;
    refresh.poll(&client, &dispatcher);
    assert!(requested(&client).is_empty());
    client.server_token = 3;
    refresh.poll(&client, &dispatcher);
    assert_eq!(requested(&client), [2, 29]);
}

#[test]
fn settings_refresh_is_owned_by_each_client() {
    let first = client();
    let second = client();
    let mut first_dispatcher = EventDispatcher::new();
    let second_dispatcher = EventDispatcher::new();
    receive(&first, &mut first_dispatcher, &settings_payload(false, 10));
    receive(&first, &mut first_dispatcher, &settings_payload(true, 10));
    SettingsRefresh::default().poll(&first, &first_dispatcher);
    assert!(requested(&first).is_empty());
    SettingsRefresh::default().poll(&second, &second_dispatcher);
    assert_eq!(requested(&second), [2, 29]);
}

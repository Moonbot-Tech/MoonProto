use super::*;
use crate::commands::engine_api::{parse_startup_state, startup_state_fixture};
use crate::events::{Event, EventDispatcher};
use crate::state::{SettingsEvent, SettingsState};

fn progress(uid: u64, phase: u8, error: &str) -> Vec<u8> {
    let mut raw = moon_streamer_runtime_fixture();
    assert_eq!(raw.len(), 96);
    raw.extend_from_slice(&uid.to_le_bytes());
    raw.push(phase);
    if phase == 4 { write_string(&mut raw, error); }
    raw
}

fn startup(runtime: &[u8]) -> Vec<u8> {
    let mut data = startup_state_fixture();
    let mut record = (runtime.len() as u32).to_le_bytes().to_vec();
    record.extend_from_slice(runtime);
    data.splice(1..18, record);
    data
}

#[test]
fn core_update_result_correlates_original_request_not_response_uid() {
    for error in ["", "Cannot download update: HTTP 404"] {
        for reply_to in [None, Some(0x1122334455667788u64)] {
            let mut raw = build_core_update(99, "MoonBot-N6", false);
            raw.truncate(raw.len() - 2);
            write_string(&mut raw, error);
            let tail = raw.len();
            if let Some(uid) = reply_to { raw.extend_from_slice(&uid.to_le_bytes()); }
            let mut settings = SettingsState::new();
            assert!(matches!(settings.apply(UICommand::parse(&raw).unwrap()),
                Some(SettingsEvent::CoreUpdateResult { reply_to: actual, version_name, is_release: false, error: reason })
                if actual == reply_to && version_name == "MoonBot-N6" && reason == error));
            if reply_to.is_some() {
                for len in tail + 1..raw.len() {
                    assert!(UICommand::parse(&raw[..len]).is_none(), "partial ReplyTo at {len}");
                }
            }
        }
    }
}

#[test]
fn core_update_progress_layout_truncation_and_future_tail() {
    for (byte, phase, error) in [
        (1, CoreUpdatePhase::Downloading, ""), (2, CoreUpdatePhase::Preparing, ""),
        (3, CoreUpdatePhase::Closing, ""), (4, CoreUpdatePhase::Failed, "HTTP 404: package missing"),
        (4, CoreUpdatePhase::Failed, ""), (4, CoreUpdatePhase::Failed, "HTTP 404 — пакет"),
    ] {
        let mut raw = progress(0x1122334455667788, byte, error);
        let UICommand::RuntimeState(state) = UICommand::parse(&raw).unwrap() else { panic!() };
        assert_eq!(state.core_update, Some(CoreUpdateProgress { request_uid: 0x1122334455667788, phase, error: error.into() }));
        assert!(state.moon_streamer.is_some());
        for len in 97..raw.len() {
            assert!(UICommand::parse(&raw[..len]).is_none(), "partial update tail at {len}");
            assert!(parse_startup_state(&startup(&raw[..len])).is_none());
        }
        raw.extend_from_slice(b"future extension");
        let UICommand::RuntimeState(future) = UICommand::parse(&raw).unwrap() else { panic!() };
        assert_eq!(future, state);
    }
    for invalid in [0, 5, 255] {
        assert!(UICommand::parse(&progress(91, invalid, "")).is_none());
    }
}

#[test]
fn core_update_progress_is_retained_in_live_and_initial_snapshots() {
    let mut dispatcher = EventDispatcher::new();
    for (uid, phase, error) in [(91, 1, ""), (91, 4, "HTTP 404"), (92, 2, ""), (92, 3, "")] {
        let before = dispatcher.snapshot();
        let previous = before.settings().runtime_state.clone();
        let raw = progress(uid, phase, error);
        dispatcher.settings.apply(UICommand::parse(&raw).unwrap());
        let current = dispatcher.settings().runtime_state.as_ref().unwrap().core_update.as_ref().unwrap();
        assert_eq!(current.request_uid, uid);
        assert_eq!(current.error, error);
        assert_eq!(before.settings().runtime_state, previous);
        let mut late_client = EventDispatcher::new();
        late_client.apply_startup_state(parse_startup_state(&startup(&raw)).unwrap());
        assert_eq!(late_client.settings().runtime_state, dispatcher.settings().runtime_state);
        assert!(late_client.take_queued_events().iter().any(|event|
            matches!(event, Event::Settings(SettingsEvent::RuntimeStateUpdated))));
        // An earlier startup response cannot overwrite an already received live stage.
        dispatcher.apply_startup_state(parse_startup_state(&startup(&progress(90, 1, ""))).unwrap());
        assert_eq!(dispatcher.settings().runtime_state, late_client.settings().runtime_state);
    }
    // The new process has no previous update in memory; do not retain a stale stage.
    dispatcher.settings.apply(UICommand::parse(&moon_streamer_runtime_fixture()).unwrap());
    assert!(dispatcher.settings().runtime_state.as_ref().unwrap().core_update.is_none());
    assert!(parse_startup_state(&startup_state_fixture()).unwrap().runtime.core_update.is_none());
}

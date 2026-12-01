/// A test build published for the connected core's platform.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreTestVersion {
    /// Version multiplied by 100, for example 773 for 7.73.
    pub version: u32,
    pub suffix: String,
    /// Archive modification time in Unix seconds (UTC). Older cores omit this field.
    pub archive_mtime: Option<i64>,
}

impl CoreTestVersion {
    /// Exact name accepted by `settings().request_core_update(name, false)`.
    pub fn name(&self) -> String {
        format!("MoonBot-{}", self.suffix)
    }

    pub fn display_name(&self) -> String {
        format!("{}.{:02} {}", self.version / 100, self.version % 100, self.suffix)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoreTestUpdateStatus {
    /// The core has not checked yet.
    Unknown,
    Checking,
    /// A successful check; `latest == None` means no test build is advertised.
    Ready,
    Failed,
}

/// Latest test-build discovery result. Checking never downloads or installs a ZIP.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreTestUpdateState {
    pub(crate) revision: u64,
    pub status: CoreTestUpdateStatus,
    /// Last successful result, retained while checking or after a check error.
    pub latest: Option<CoreTestVersion>,
    pub error: String,
}

pub(crate) fn parse(data: &[u8]) -> Option<CoreTestUpdateState> {
    use crate::commands::registry::read_string;
    let revision = u64::from_le_bytes(data.get(..8)?.try_into().ok()?);
    let status = match *data.get(8)? {
        0 => CoreTestUpdateStatus::Unknown,
        1 => CoreTestUpdateStatus::Checking,
        2 => CoreTestUpdateStatus::Ready,
        3 => CoreTestUpdateStatus::Failed,
        _ => return None,
    };
    let version = u32::try_from(i32::from_le_bytes(data.get(9..13)?.try_into().ok()?)).ok()?;
    let mut pos = 13;
    let suffix = read_string(data, &mut pos)?;
    let error = read_string(data, &mut pos)?;
    let archive_mtime = if pos == data.len() {
        None
    } else {
        let time = crate::commands::strict_read::read_i64(data, &mut pos)?;
        if (version == 0 && time != 0) || (version > 0 && time <= 0) { return None; }
        Some(time)
    };
    let latest = if version == 0 {
        if !suffix.is_empty() { return None; }
        None
    } else {
        if suffix.is_empty() || suffix.len() > 16 || !suffix.as_bytes()[0].is_ascii_uppercase()
            || !suffix.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()) { return None; }
        Some(CoreTestVersion { version, suffix, archive_mtime })
    };
    Some(CoreTestUpdateState { revision, status, latest, error })
}

#[cfg(test)]
pub(crate) fn fixture(revision: u64, status: u8, version: i32, suffix: &str, error: &str) -> Vec<u8> {
    let mut out = Vec::new();
    crate::commands::ui::write_header(&mut out, 67, 42);
    out.extend_from_slice(&revision.to_le_bytes());
    out.push(status);
    out.extend_from_slice(&version.to_le_bytes());
    crate::commands::registry::write_string(&mut out, suffix);
    crate::commands::registry::write_string(&mut out, error);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::ui::{UICommand, is_startup_state_payload};
    use crate::state::{SettingsEvent, SettingsState};

    #[test]
    fn test_update_wire_and_build_names() {
        let bytes = fixture(2, 2, 773, "N8", "");
        assert_eq!(bytes.iter().map(|b| format!("{b:02X}")).collect::<String>(),
            "4304002A000000000000000200000000000000020503000002004E380000");
        let UICommand::TestUpdateState(state) = UICommand::parse(&bytes).unwrap() else { panic!() };
        assert_eq!(state.status, CoreTestUpdateStatus::Ready);
        let build = state.latest.as_ref().unwrap();
        assert_eq!(build.name(), "MoonBot-N8");
        assert_eq!(build.display_name(), "7.73 N8");
        assert_eq!(build.archive_mtime, None);
        assert!(is_startup_state_payload(&bytes));
        assert_eq!(&crate::commands::ui::build_check_test_update(42)[..],
            &[68, 4, 0, 42, 0, 0, 0, 0, 0, 0, 0]);
        for len in 0..bytes.len() { assert!(UICommand::parse(&bytes[..len]).is_none(), "{len}"); }
        for bytes in [fixture(1, 4, 773, "N8", ""), fixture(1, 2, -1, "N8", ""),
            fixture(1, 2, 773, "../N8", ""), fixture(1, 2, 0, "N8", "")] {
            assert!(UICommand::parse(&bytes).is_none());
        }
    }

    #[test]
    fn archive_time_is_optional_on_legacy_packets_and_complete_when_present() {
        let legacy = fixture(2, 2, 773, "N8", "");
        let mut wire = legacy.clone();
        wire.extend_from_slice(&1796156614_i64.to_le_bytes());
        let UICommand::TestUpdateState(state) = UICommand::parse(&wire).unwrap() else { panic!() };
        assert_eq!(state.latest.as_ref().unwrap().archive_mtime, Some(1796156614));
        for len in legacy.len() + 1..wire.len() { assert!(UICommand::parse(&wire[..len]).is_none()); }
        let mut empty = fixture(3, 2, 0, "", "");
        empty.extend_from_slice(&0_i64.to_le_bytes());
        let UICommand::TestUpdateState(state) = UICommand::parse(&empty).unwrap() else { panic!() };
        assert!(state.latest.is_none());
    }

    #[test]
    fn test_update_reordering_errors_and_empty_offer() {
        let mut settings = SettingsState::default();
        for (revision, status, version, suffix, error) in [
            (0, 0, 0, "", ""), (1, 1, 0, "", ""), (2, 2, 773, "N8", ""),
            (3, 1, 773, "N8", ""), (4, 3, 773, "N8", "HTTP 503"), (5, 2, 0, "", ""),
        ] {
            assert!(matches!(settings.apply(UICommand::parse(&fixture(revision, status, version, suffix, error)).unwrap()),
                Some(SettingsEvent::TestUpdateChanged)));
            let retained = settings.test_update.clone().unwrap();
            assert_eq!(retained.error, error);
            assert_eq!(retained.latest.is_some(), version != 0);
            assert!(settings.apply(UICommand::parse(&fixture(revision, status, version, suffix, error)).unwrap()).is_none());
            if revision > 0 {
                assert!(settings.apply(UICommand::parse(&fixture(revision - 1, 1, 0, "", "")).unwrap()).is_none());
            }
            assert_eq!(settings.test_update.as_ref(), Some(&retained));
        }
    }

    #[test]
    fn startup_snapshot_recovers_test_update_without_rolling_back_newer_push() {
        use crate::commands::engine_api::{parse_startup_state, startup_state_fixture};
        let mut data = startup_state_fixture();
        assert!(parse_startup_state(&data).unwrap().test_update.is_none());
        let wire = fixture(2, 2, 773, "N8", "");
        data.extend_from_slice(&(wire.len() as u32).to_le_bytes());
        data.extend_from_slice(&wire);
        let mut dispatcher = crate::events::EventDispatcher::new();
        dispatcher.apply_startup_state(parse_startup_state(&data).unwrap());
        assert_eq!(dispatcher.snapshot().settings().test_update.as_ref().unwrap().latest.as_ref().unwrap().name(), "MoonBot-N8");
        dispatcher.settings.apply(UICommand::parse(&fixture(3, 3, 773, "N8", "offline")).unwrap());
        dispatcher.apply_startup_state(parse_startup_state(&data).unwrap());
        assert_eq!(dispatcher.snapshot().settings().test_update.as_ref().unwrap().error, "offline");
    }
}

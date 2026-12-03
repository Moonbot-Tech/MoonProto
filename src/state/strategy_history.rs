//! Requested core-owned edit history, independent of the live strategy list.

use crate::commands::strat_history::{HistoryPage, HistoryRequest};
use crate::MoonTime;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::mpsc;
use std::time::{Duration, Instant};

const PAGE_TIMEOUT: Duration = Duration::from_millis(crate::api_pending::DEFAULT_PENDING_TIMEOUT_MS as u64);

/// One field's values as recorded by the core. Strings preserve full integer precision.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct StrategyHistoryChange {
    pub field: String,
    pub old: String,
    pub new: String,
}

/// One saved edit. IDs order edits even when their UTC timestamps are equal.
#[derive(Debug, Clone, PartialEq)]
pub struct StrategyHistoryEdit {
    pub id: i64,
    pub at: MoonTime,
    /// Zero identifies the core's local edit path; other values identify a protocol client.
    /// This is not an authenticated human identity.
    pub client_id: u64,
    pub changes: Vec<StrategyHistoryChange>,
}

/// Complete core history for the requested UTC interval, with its coverage boundary.
#[derive(Debug, Clone, PartialEq)]
pub struct StrategyHistory {
    pub strategy_id: u64,
    pub from: MoonTime,
    pub until: MoonTime,
    /// The core started recording at this instant. Earlier edits are unavailable, not an empty history.
    pub since: MoonTime,
    pub edits: Vec<StrategyHistoryEdit>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StrategyHistoryError {
    /// No response within the normal request timeout, including cores without this feature.
    Unavailable,
    /// The connection changed or the runtime stopped before the whole result arrived.
    Interrupted,
    InvalidResponse,
    Core(String),
}

impl std::fmt::Display for StrategyHistoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable => f.write_str("strategy history is unavailable: no core response"),
            Self::Interrupted => f.write_str("strategy history request was interrupted"),
            Self::InvalidResponse => f.write_str("invalid strategy history response"),
            Self::Core(error) => f.write_str(error),
        }
    }
}

impl std::error::Error for StrategyHistoryError {}

/// Nonblocking result of `strategies().request_history()`. ActiveLib handles all pages and UTF-8 fragments.
#[derive(Debug)]
pub struct StrategyHistoryTicket {
    pub(crate) reply: mpsc::Receiver<Result<StrategyHistory, StrategyHistoryError>>,
}

impl StrategyHistoryTicket {
    /// Consume the completed result once. `None` means the request is still in progress.
    pub fn try_result(&self) -> Result<Option<StrategyHistory>, StrategyHistoryError> {
        match self.reply.try_recv() {
            Ok(result) => result.map(Some),
            Err(mpsc::TryRecvError::Empty) => Ok(None),
            Err(mpsc::TryRecvError::Disconnected) => Err(StrategyHistoryError::Interrupted),
        }
    }
}

pub(crate) type HistoryReply = mpsc::Sender<Result<StrategyHistory, StrategyHistoryError>>;

struct PendingHistory {
    request: HistoryRequest,
    reply: HistoryReply,
    deadline: Instant,
    since_ms: Option<i64>,
    edits: Vec<StrategyHistoryEdit>,
    partial: Vec<u8>,
    edit_id: i64,
    at_ms: i64,
    total: u32,
}

#[derive(Default)]
pub(crate) struct StrategyHistoryRequests {
    pending: HashMap<u64, PendingHistory>,
}

impl StrategyHistoryRequests {
    pub(crate) fn begin(&mut self, request: HistoryRequest, reply: HistoryReply, now: Instant) {
        self.pending.insert(request.uid, PendingHistory {
            request, reply, deadline: now + PAGE_TIMEOUT, since_ms: None, edits: Vec::new(),
            partial: Vec::new(), edit_id: 0, at_ms: 0, total: 0,
        });
    }

    pub(crate) fn fail(&mut self, uid: u64, error: StrategyHistoryError) {
        if let Some(pending) = self.pending.remove(&uid) {
            let _ = pending.reply.send(Err(error));
        }
    }

    pub(crate) fn interrupt(&mut self) {
        for (_, pending) in self.pending.drain() {
            let _ = pending.reply.send(Err(StrategyHistoryError::Interrupted));
        }
    }

    pub(crate) fn tick(&mut self, now: Instant) {
        self.pending.retain(|_, pending| {
            if now < pending.deadline { return true; }
            let _ = pending.reply.send(Err(StrategyHistoryError::Unavailable));
            false
        });
    }

    pub(crate) fn on_page(&mut self, page: HistoryPage, now: Instant) -> Option<HistoryRequest> {
        // A fresh wire UID per page makes late/duplicate responses harmless, including repeated edit IDs.
        let mut pending = self.pending.remove(&page.uid)?;
        match pending.apply(page) {
            Ok(false) => {
                let result = StrategyHistory {
                    strategy_id: pending.request.strategy_id,
                    from: MoonTime::from_unix_millis(pending.request.from_ms),
                    until: MoonTime::from_unix_millis(pending.request.until_ms),
                    since: MoonTime::from_unix_millis(pending.since_ms.expect("validated end page")),
                    edits: pending.edits,
                };
                let _ = pending.reply.send(Ok(result));
                None
            }
            Ok(true) => {
                pending.request.uid = rand::random();
                pending.deadline = now + PAGE_TIMEOUT;
                let request = pending.request;
                self.pending.insert(request.uid, pending);
                Some(request)
            }
            Err(error) => {
                let _ = pending.reply.send(Err(error));
                None
            }
        }
    }
}

#[derive(Deserialize)]
struct EditBody {
    client_id: String,
    changes: Vec<StrategyHistoryChange>,
}

impl PendingHistory {
    fn apply(&mut self, page: HistoryPage) -> Result<bool, StrategyHistoryError> {
        use StrategyHistoryError::InvalidResponse;
        if page.status == 2 {
            return Err(StrategyHistoryError::Core(String::from_utf8(page.data).map_err(|_| InvalidResponse)?));
        }
        if page.since_ms < 0 || self.since_ms.is_some_and(|since| since != page.since_ms) {
            return Err(InvalidResponse);
        }
        self.since_ms = Some(page.since_ms);
        if page.status == 0 {
            return if self.partial.is_empty() && page.edit_id == 0 && page.total == 0 && page.data.is_empty() {
                Ok(false)
            } else { Err(InvalidResponse) };
        }
        if page.status != 1 || page.edit_id <= self.request.after_id || page.at_ms < self.request.from_ms
            || page.at_ms >= self.request.until_ms || page.total == 0 || page.data.is_empty() {
            return Err(InvalidResponse);
        }
        if self.partial.is_empty() {
            self.edit_id = page.edit_id;
            self.at_ms = page.at_ms;
            self.total = page.total;
        } else if (page.edit_id, page.at_ms, page.total) != (self.edit_id, self.at_ms, self.total) {
            return Err(InvalidResponse);
        }
        let size = self.partial.len().checked_add(page.data.len()).ok_or(InvalidResponse)?;
        if size > self.total as usize { return Err(InvalidResponse); }
        if self.partial.is_empty() {
            self.partial = page.data;
        } else {
            self.partial.try_reserve(page.data.len()).map_err(|_| InvalidResponse)?;
            self.partial.extend_from_slice(&page.data);
        }
        if size < self.total as usize {
            self.request.offset = size as u32;
        } else {
            let body: EditBody = serde_json::from_slice(&self.partial).map_err(|_| InvalidResponse)?;
            let client_id = body.client_id.parse().map_err(|_| InvalidResponse)?;
            self.edits.push(StrategyHistoryEdit {
                id: self.edit_id, at: MoonTime::from_unix_millis(self.at_ms), client_id, changes: body.changes,
            });
            self.partial.clear();
            self.request.after_id = self.edit_id;
            self.request.offset = 0;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests;

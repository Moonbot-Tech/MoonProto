//! Absolute stop-loss changes confirmed by the core receipt for this exact action.

use super::*;
use std::sync::mpsc;
use std::time::{Duration, Instant};

const CONFIRM_TIMEOUT: Duration = Duration::from_millis(crate::api_pending::DEFAULT_PENDING_TIMEOUT_MS as u64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopLossOutcome {
    /// The core acknowledged this exact action and returned its previous settings.
    Applied,
    /// The core acknowledged the action; its previous settings already matched.
    Unchanged,
    /// Local validation or the core refused the operation.
    Rejected(&'static str),
    /// The change may have reached the core. Never automatically resubmit it.
    Unknown(&'static str),
}

/// Outcome for the selected core's order, suitable for an application operation log.
#[derive(Debug, Clone, PartialEq)]
pub struct StopLossResult {
    pub order_uid: u64,
    /// Core settings immediately before this action, returned in its matching receipt.
    /// Absent if the core did not acknowledge applying this action.
    pub previous: Option<StopSettings>,
    pub requested_price: f64,
    pub outcome: StopLossOutcome,
}

/// Nonblocking core confirmation, unlike the admission-only `OrderActionTicket`.
#[derive(Debug)]
pub struct StopLossTicket {
    pub order_uid: u64,
    pub(crate) reply: mpsc::Receiver<StopLossResult>,
}

impl StopLossTicket {
    /// Consume the result once. `None` means it is pending; a stopped runtime leaves the outcome unknown.
    pub fn try_result(&self) -> Result<Option<StopLossResult>, crate::MoonClientError> {
        match self.reply.try_recv() {
            Ok(result) => Ok(Some(result)),
            Err(mpsc::TryRecvError::Empty) => Ok(None),
            Err(mpsc::TryRecvError::Disconnected) => Err(crate::MoonClientError::RuntimeStopped),
        }
    }
}

#[derive(Debug)]
pub(super) struct PendingStopLoss {
    action_id: u64,
    result: StopLossResult,
    reply: mpsc::Sender<StopLossResult>,
    deadline: Instant,
}

impl PendingStopLoss {
    fn finish(mut self, outcome: StopLossOutcome) {
        self.result.outcome = outcome;
        let _ = self.reply.send(self.result);
    }
}

fn matches_price(stops: &StopSettings, price: f64) -> bool {
    bool::from(stops.stop_loss_on) && bool::from(stops.sl_fixed) && stops.sl_level == price
}

impl OrderState {
    pub(crate) fn begin_stop_loss(
        &mut self,
        uid: u64,
        price: f64,
        reply: mpsc::Sender<StopLossResult>,
        now: Instant,
    ) -> Option<(u64, OrderCommandPayload)> {
        let action_id = crate::commands::trade::next_order_action_id();
        let pending = PendingStopLoss {
            action_id,
            result: StopLossResult { order_uid: uid, previous: None, requested_price: price,
                outcome: StopLossOutcome::Unknown("awaiting core stop receipt") },
            reply, deadline: now + CONFIRM_TIMEOUT,
        };
        let Some(order) = self.read.map.get(&uid) else {
            pending.finish(StopLossOutcome::Rejected("order is unavailable"));
            return None;
        };
        if !matches!(order.status, OrderWorkerStatus::BuyDone | OrderWorkerStatus::SellSet)
            || order.job_is_done || order.pending_cancel {
            pending.finish(StopLossOutcome::Rejected("order is not an open position"));
            return None;
        }
        if !price.is_finite() || price <= 0.0 {
            pending.finish(StopLossOutcome::Rejected("stop price must be finite and positive"));
            return None;
        }
        self.finish_stop_loss(uid, StopLossOutcome::Unknown("superseded by a newer local stop request"));
        self.stop_loss_requests.insert(uid, pending);
        Some((action_id, OrderCommandPayload::StopLoss { order_id: uid, price }))
    }

    pub(crate) fn finish_stop_loss(&mut self, uid: u64, outcome: StopLossOutcome) {
        if let Some(pending) = self.stop_loss_requests.remove(&uid) { pending.finish(outcome); }
    }

    pub(crate) fn interrupt_stop_losses(&mut self) {
        for (_, pending) in self.stop_loss_requests.drain() {
            pending.finish(StopLossOutcome::Unknown("connection changed before confirmation"));
        }
    }

    pub(crate) fn tick_stop_losses(&mut self, now: Instant) {
        self.stop_loss_requests.retain(|_, pending| {
            if now < pending.deadline { return true; }
            pending.result.outcome = StopLossOutcome::Unknown("core stop confirmation timed out");
            let _ = pending.reply.send(pending.result.clone());
            false
        });
    }

    pub(crate) fn complete_stop_loss(&mut self, action_id: u64, uid: u64, previous: Option<StopSettings>) {
        if !self.stop_loss_requests.get(&uid).is_some_and(|pending| pending.action_id == action_id) { return; }
        let mut pending = self.stop_loss_requests.remove(&uid).unwrap();
        pending.result.previous = previous;
        let outcome = match previous {
            Some(stops) if matches_price(&stops, pending.result.requested_price) => StopLossOutcome::Unchanged,
            Some(_) => StopLossOutcome::Applied,
            None => StopLossOutcome::Rejected("core refused stop change"),
        };
        pending.finish(outcome);
    }
}

#[cfg(test)]
mod tests;

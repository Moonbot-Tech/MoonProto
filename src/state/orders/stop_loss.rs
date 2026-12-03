//! Absolute stop-loss changes confirmed by received canonical stop sections.

use super::*;
use std::sync::mpsc;
use std::time::{Duration, Instant};

const CONFIRM_TIMEOUT: Duration = Duration::from_millis(crate::api_pending::DEFAULT_PENDING_TIMEOUT_MS as u64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopLossOutcome {
    /// A fresh core stop-settings section reported the requested enabled, fixed-price stop.
    Applied,
    /// The core's retained settings already matched; no command was sent.
    Unchanged,
    /// Nothing was dispatched.
    Rejected(&'static str),
    /// The change may have reached the core. Never automatically resubmit it.
    Unknown(&'static str),
}

/// Outcome for the selected core's order, suitable for an application operation log.
#[derive(Debug, Clone, PartialEq)]
pub struct StopLossResult {
    pub order_uid: u64,
    /// The last received core settings at dispatch; absent when the order/settings were unavailable.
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
    ) -> Option<OrderCommandPayload> {
        let previous = self.mirrors.get(&uid)
            .filter(|mirror| mirror.seen_rev[OSEC_STOPS] != 0)
            .map(|mirror| mirror.state.stops());
        let pending = PendingStopLoss {
            result: StopLossResult { order_uid: uid, previous, requested_price: price,
                outcome: StopLossOutcome::Unknown("awaiting core stop settings") },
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
        let Some(previous) = previous else {
            pending.finish(StopLossOutcome::Rejected("core stop settings have not arrived"));
            return None;
        };
        if !price.is_finite() || price <= 0.0 {
            pending.finish(StopLossOutcome::Rejected("stop price must be finite and positive"));
            return None;
        }
        // Preserve any newer local settings intent as well as every non-SL field. The result
        // records the canonical previous stop, never the optimistic projection as a core fact.
        let requested = order.stops.with_stop_loss_fixed(price, order.stops.sl_spread);
        if !self.stop_loss_requests.contains_key(&uid) && order.stops == previous && matches_price(&previous, price) {
            pending.finish(StopLossOutcome::Unchanged);
            return None;
        }
        self.finish_stop_loss(uid, StopLossOutcome::Unknown("superseded by a newer local stop request"));
        self.order_mut(uid).expect("checked order").stops = requested;
        self.stop_loss_requests.insert(uid, pending);
        Some(OrderCommandPayload::Stops { order_id: uid, stops: requested })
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

    /// Called only for successfully merged wire sections, never catalog reconciliation or local edits.
    pub(super) fn observe_stop_loss(&mut self, uid: u64, applied_mask: u16) {
        let Some(pending) = self.stop_loss_requests.get(&uid) else { return };
        let Some(mirror) = self.mirrors.get(&uid) else { return };
        if applied_mask & (1 << OSEC_STOPS) != 0 && matches_price(&mirror.state.stops(), pending.result.requested_price) {
            self.finish_stop_loss(uid, StopLossOutcome::Applied);
        } else if mirror.state.is_terminal() {
            self.finish_stop_loss(uid, StopLossOutcome::Unknown("order closed before confirmation"));
        }
    }
}

#[cfg(test)]
mod tests;

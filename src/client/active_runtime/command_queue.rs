//! Bind queued application intent to the market universe in which it was submitted.

use super::*;
use std::sync::atomic::AtomicU64;

struct QueuedCommand {
    generation: u64,
    command: RuntimeCommand,
}

#[derive(Clone)]
pub(super) struct RuntimeSender {
    tx: mpsc::Sender<QueuedCommand>,
    generation: Arc<AtomicU64>,
}

pub(super) struct RuntimeReceiver {
    rx: mpsc::Receiver<QueuedCommand>,
    generation: Arc<AtomicU64>,
}

pub(super) fn runtime_channel() -> (RuntimeSender, RuntimeReceiver) {
    let (tx, rx) = mpsc::channel();
    let generation = Arc::new(AtomicU64::new(0));
    (RuntimeSender { tx, generation: generation.clone() }, RuntimeReceiver { rx, generation })
}

impl RuntimeSender {
    pub(super) fn send(&self, command: RuntimeCommand) -> Result<(), mpsc::SendError<RuntimeCommand>> {
        self.tx.send(QueuedCommand { generation: self.generation.load(Ordering::Acquire), command })
            .map_err(|error| mpsc::SendError(error.0.command))
    }
}

impl RuntimeReceiver {
    pub(super) fn discard_previous_market(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
    }

    pub(super) fn try_recv(&self) -> Result<RuntimeCommand, mpsc::TryRecvError> {
        loop {
            let queued = self.rx.try_recv()?;
            if queued.generation == self.generation.load(Ordering::Acquire)
                || matches!(queued.command, RuntimeCommand::Stop) {
                return Ok(queued.command);
            }
            reject_obsolete_command(queued.command);
        }
    }
}

pub(super) fn reject_obsolete_command(command: RuntimeCommand) {
    match command {
        RuntimeCommand::GuardedOrder { reply, .. } => { let _ = reply.send(false); }
        RuntimeCommand::StopLoss { uid, price, reply } => {
            let _ = reply.send(crate::StopLossResult {
                order_uid: uid, previous: None, requested_price: price,
                outcome: crate::StopLossOutcome::Rejected("market changed before dispatch"),
            });
        }
        RuntimeCommand::StrategyHistory { reply, .. } => {
            let _ = reply.send(Err(crate::StrategyHistoryError::Interrupted));
        }
        _ => {}
    }
}

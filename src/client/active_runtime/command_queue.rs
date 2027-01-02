//! Bind queued application intent to the market universe in which it was submitted.

use super::*;
use std::sync::Weak;

struct QueuedCommand {
    generation: u64,
    command: RuntimeCommand,
}

#[derive(Default)]
pub(in crate::client) struct RuntimeControl {
    generation: AtomicU64,
    pub(in crate::client) idle_ms: AtomicU64,
    pub(in crate::client) poller: Mutex<Weak<Poller>>,
}

impl RuntimeControl {
    fn wake(&self) {
        let poller = self.poller.lock().upgrade();
        if let Some(poller) = poller {
            if let Err(error) = poller.notify() {
                log::warn!(target: "moonproto::client", "UDP poller notification failed: {error}");
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct RuntimeSender {
    tx: mpsc::Sender<QueuedCommand>,
    control: Arc<RuntimeControl>,
}

pub(super) struct RuntimeReceiver {
    rx: mpsc::Receiver<QueuedCommand>,
    pub(super) control: Arc<RuntimeControl>,
}

pub(super) fn runtime_channel() -> (RuntimeSender, RuntimeReceiver) {
    let (tx, rx) = mpsc::channel();
    let control = Arc::new(RuntimeControl::default());
    (RuntimeSender { tx, control: control.clone() }, RuntimeReceiver { rx, control })
}

impl RuntimeSender {
    pub(super) fn send(&self, command: RuntimeCommand) -> Result<(), mpsc::SendError<RuntimeCommand>> {
        self.tx.send(QueuedCommand { generation: self.control.generation.load(Ordering::Acquire), command })
            .map_err(|error| mpsc::SendError(error.0.command))?;
        // Notify after enqueue. The poller also remembers a wake just before wait().
        self.control.wake();
        Ok(())
    }

    pub(super) fn set_idle_wait(&self, wait: Option<Duration>) {
        let millis = wait.map_or(0, |d| d.as_millis().clamp(DEFAULT_SLEEP_MS as u128, 100) as u64);
        if self.control.idle_ms.swap(millis, Ordering::Relaxed) != millis {
            self.control.wake();
        }
    }
}

impl RuntimeReceiver {
    pub(super) fn discard_previous_market(&self) {
        self.control.generation.fetch_add(1, Ordering::AcqRel);
    }

    pub(super) fn try_recv(&self) -> Result<RuntimeCommand, mpsc::TryRecvError> {
        loop {
            let queued = self.rx.try_recv()?;
            if queued.generation == self.control.generation.load(Ordering::Acquire)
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

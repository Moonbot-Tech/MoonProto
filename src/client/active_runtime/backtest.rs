//! Independent historical calculations on the connected core.

use super::commands::RuntimeCommand;
use super::{MoonClient, RuntimeSender};
use crate::BacktestError;
use crate::commands::backtest::{self, BacktestId, BacktestInput, BacktestState, BacktestTicket};
use std::sync::mpsc;

/// Upload sources, run backtests and read their results on the core.
///
/// Every method queues one encrypted request and returns at once.
#[derive(Clone)]
pub struct MoonBacktest {
    pub(super) tx: RuntimeSender,
}

impl MoonClient {
    /// Older cores receive no requests and return `BacktestError::Unsupported`.
    pub fn backtest(&self) -> MoonBacktest {
        MoonBacktest { tx: self.tx.clone() }
    }
}

impl MoonBacktest {
    /// A successful reply means the run was accepted (0%). Keep the ID for get and stop.
    pub fn start(&self, id: BacktestId, input: BacktestInput<'_>, settings: &[u8])
        -> Result<BacktestTicket<()>, BacktestError>
    {
        let data = backtest::start(id, input, settings).map_err(BacktestError::InvalidRequest)?;
        self.submit(data, empty)
    }

    /// Wait for this ticket before polling again. The final reply includes all result sections.
    pub fn get(&self, id: BacktestId) -> Result<BacktestTicket<BacktestState>, BacktestError> {
        self.submit(backtest::request(id, backtest::GET), backtest::parse_state)
    }

    /// Ask the core to stop this run. Use get to distinguish cancellation from a completed run.
    pub fn stop(&self, id: BacktestId) -> Result<BacktestTicket<()>, BacktestError> {
        self.submit(backtest::request(id, backtest::STOP), empty)
    }

    fn submit<T>(&self, mut payload: Vec<u8>, decode: fn(Vec<u8>) -> Option<T>)
        -> Result<BacktestTicket<T>, BacktestError>
    {
        backtest::finish(&mut payload);
        let (reply, receiver) = mpsc::channel();
        let deadline = backtest::deadline(&payload);
        self.tx.send(RuntimeCommand::Backtest { payload, deadline, reply }).map_err(|_| BacktestError::Interrupted)?;
        Ok(BacktestTicket::new(receiver, deadline, decode))
    }
}

fn empty(data: Vec<u8>) -> Option<()> {
    data.is_empty().then_some(())
}

//! Backtests use the standard Engine API request and response registry.

use super::engine_api::{EngineMethod, EngineResponse};
use super::engine_request::build_engine_request;
use super::strategy_serializer::StrategyBatchBuilder;
use super::strict_read::read_u32;
use std::sync::mpsc;
use std::time::{Duration, Instant};

pub(crate) const CAPABILITY: u32 = 2;
pub(crate) const START: u8 = 1;
pub(crate) const GET: u8 = 2;
pub(crate) const STOP: u8 = 3;

/// Accounting for the encrypted envelope and the Engine API header.
pub const BACKTEST_MAX_DATA: usize = crate::protocol::wide::OBJECT_LIMIT - 96;
// At the transport floor (256 KiB/s) one full transfer can take over four minutes.
// Allow half that rate for competing traffic. Get may return the entire result.
pub(crate) fn deadline(payload: &[u8]) -> Instant {
    let bytes = if payload[ENGINE_HEADER + 1] == GET { BACKTEST_MAX_DATA } else { payload.len() };
    Instant::now() + Duration::from_secs(60 + bytes.div_ceil(128 * 1024) as u64)
}

/// Private key of a single run on one core. Generate a fresh key per run.
/// Keep it until you have received the result and started any comparison.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct BacktestId([u8; 16]);

impl BacktestId {
    /// Create a new random key.
    pub fn random() -> Self {
        loop {
            if let Some(id) = Self::from_bytes(rand::random()) {
                return id;
            }
        }
    }

    /// Restore a saved key. An all-zero value is not a key.
    pub fn from_bytes(bytes: [u8; 16]) -> Option<Self> {
        (bytes != [0; 16]).then_some(Self(bytes))
    }

    /// Raw key for private application storage. Do not log it.
    pub fn to_bytes(self) -> [u8; 16] {
        self.0
    }
}

impl std::fmt::Debug for BacktestId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BacktestId(<redacted>)")
    }
}

impl crate::MoonStateSnapshot {
    /// Capture once after balance synchronization and reuse the amount across comparisons.
    /// The shared futures wallet is in USD. Spot uses the markets visible to this core.
    /// For COIN-M, use one collateral per run. The market selects its cross wallet.
    /// Returns None when the account type, required market or a held asset's ask is unavailable.
    pub fn backtest_balance(&self, market: &str) -> Option<f64> {
        use crate::{AccountTotals, BaseCurrency, ExchangeCode, ExchangeTypeMask};
        let info = self.server_info();
        if info.exchange_code == Some(ExchangeCode::QBinance) {
            return self.markets().get(market).map(|m| m.with(|row| row.asset_balance_full));
        }
        let balances = self.balances();
        let wallet = balances.global();
        if info.supports(ExchangeTypeMask::FUTURES) {
            return Some(match balances.account_totals {
                AccountTotals::SharedUsd { wallet_usd, .. } => wallet_usd,
                _ => wallet.btc_balance_full,
            });
        }
        if !info.supports(ExchangeTypeMask::SPOT) {
            return None;
        }
        // On unified accounts, available funds may already exclude margin for unrelated trades.
        let mut total = match (info.exchange_code?, info.base_currency_code) {
            (ExchangeCode::ByBit | ExchangeCode::BitGet | ExchangeCode::OKX, _) => wallet.btc_balance_full,
            // The trading balance already deducts the fee reserve in these two currencies.
            (ExchangeCode::Binance, Some(BaseCurrency::BNB)) | (ExchangeCode::Huobi, Some(BaseCurrency::HTX)) =>
                wallet.special_coin_balance + wallet.btc_balance_locked,
            _ => wallet.btc_balance_total + wallet.btc_balance_locked,
        };
        for market in self.markets().iter() {
            let (amount, ask) = market.with(|m| {
                let amount = if m.is_btc_market { m.initial_balance + m.locked_balance } else { 0.0 };
                (amount, m.price.last_ask)
            });
            if amount == 0.0 {
                continue;
            }
            if ask <= 0.0 || !ask.is_finite() {
                return None;
            }
            total += amount * ask;
        }
        Some(total)
    }

    /// Build the strategy section of a run using this core's schema.
    /// This accepts local edits without updating active strategies on the core.
    pub fn backtest_strategies(&self, rows: &[crate::StrategySnapshot]) -> Option<Vec<u8>> {
        if rows.is_empty() || rows.len() > u16::MAX as usize {
            return None;
        }
        let schema = self.strats().strategy_schema_raw()?;
        let mut batch = StrategyBatchBuilder::new(self.strats().strategy_schema()?);
        batch.write_strategies(rows.iter(), |_| None);
        let snapshot = batch.finalize();
        let mut out = Vec::with_capacity(8 + schema.len() + snapshot.len());
        for bytes in [schema, snapshot.as_slice()] {
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(bytes);
        }
        Some(out)
    }
}

/// One full market series. Times are UTC Unix milliseconds, quantities positive for buys.
#[derive(Clone, Copy)]
pub enum BacktestSource<'a> {
    Bin(&'a [u8]),
    /// Rows of (f64 time, f32 price, f32 signed quantity), little-endian.
    Trades(&'a [u8]),
    /// Rows of (f64 time, f32 value), little-endian.
    Prices(&'a [u8]),
}

/// Choose exactly one way to supply the market history.
#[derive(Clone, Copy)]
pub enum BacktestInput<'a> {
    Sources(&'a [BacktestSource<'a>]),
    /// Reuse the immutable inputs of a recent run, with new settings.
    Reuse(BacktestId),
    /// Saved chart of a closed trade on the connected core.
    Report(i64),
}

#[derive(Debug, PartialEq, Eq)]
pub enum BacktestState {
    /// Completed share in ten-thousandths. Completion returns the result directly.
    Running(u16),
    Complete(BacktestResult),
    Cancelled,
}

/// All three sections borrow the same reply buffer.
#[derive(Debug, PartialEq, Eq)]
pub struct BacktestResult {
    data: Vec<u8>,
    sections: [std::ops::Range<usize>; 3],
}

impl BacktestResult {
    pub fn summary(&self) -> &[u8] { &self.data[self.sections[0].clone()] }
    pub fn deals(&self) -> &[u8] { &self.data[self.sections[1].clone()] }
    pub fn annotations(&self) -> &[u8] { &self.data[self.sections[2].clone()] }
}

/// Why a request has no result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BacktestError {
    /// The connected core does not advertise backtests; nothing was sent.
    Unsupported,
    InvalidRequest(&'static str),
    TimedOut,
    /// The connection changed or the runtime stopped; the core may still have applied the request.
    Interrupted,
    InvalidResponse,
    /// The core rejected the request or the calculation failed.
    Core { code: i32, message: String },
}

impl std::fmt::Display for BacktestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unsupported => f.write_str("the connected core does not support backtests"),
            Self::InvalidRequest(reason) => write!(f, "invalid backtest request: {reason}"),
            Self::TimedOut => f.write_str("backtest request timed out"),
            Self::Interrupted => f.write_str("backtest request was interrupted"),
            Self::InvalidResponse => f.write_str("invalid backtest response"),
            Self::Core { code, message } => write!(f, "backtest error {code}: {message}"),
        }
    }
}

impl std::error::Error for BacktestError {}

type Response = mpsc::Receiver<EngineResponse>;
pub(crate) type BacktestReply = mpsc::Sender<Result<Response, BacktestError>>;

/// Poll from the caller. No background work is scheduled while backtests are unused.
#[derive(Debug)]
pub struct BacktestTicket<T> {
    queued: mpsc::Receiver<Result<Response, BacktestError>>,
    response: Option<Response>,
    deadline: Instant,
    decode: fn(Vec<u8>) -> Option<T>,
}

impl<T> BacktestTicket<T> {
    pub(crate) fn new(
        queued: mpsc::Receiver<Result<Response, BacktestError>>,
        deadline: Instant,
        decode: fn(Vec<u8>) -> Option<T>,
    ) -> Self {
        Self { queued, response: None, deadline, decode }
    }

    /// Consume the response once. A timeout does not cancel the calculation on the core.
    pub fn try_result(&mut self) -> Result<Option<T>, BacktestError> {
        if self.response.is_none() {
            match self.queued.try_recv() {
                Ok(rx) => self.response = Some(rx?),
                Err(mpsc::TryRecvError::Disconnected) => return Err(BacktestError::Interrupted),
                Err(mpsc::TryRecvError::Empty) => {}
            }
        }
        if let Some(rx) = &self.response {
            match rx.try_recv() {
                Ok(response) => return (self.decode)(response_body(response)?)
                    .map(Some).ok_or(BacktestError::InvalidResponse),
                Err(mpsc::TryRecvError::Disconnected) => return Err(BacktestError::Interrupted),
                Err(mpsc::TryRecvError::Empty) => {}
            }
        }
        if Instant::now() >= self.deadline {
            return Err(BacktestError::TimedOut);
        }
        Ok(None)
    }
}

pub(crate) fn start(id: BacktestId, input: BacktestInput<'_>, settings: &[u8]) -> Result<Vec<u8>, &'static str> {
    if settings.is_empty() {
        return Err("invalid settings size");
    }
    let mut data = request(id, START);
    match input {
        BacktestInput::Sources(sources) => {
            if sources.is_empty() || sources.len() > 8192 {
                return Err("invalid source count");
            }
            data.push(0);
            data.extend_from_slice(&(sources.len() as u16).to_le_bytes());
            for source in sources {
                let (kind, bytes) = match *source {
                    BacktestSource::Bin(b) if !b.is_empty() => (1, b),
                    BacktestSource::Trades(b) if b.len() % 16 == 0 => (2, b),
                    BacktestSource::Prices(b) if b.len() % 12 == 0 => (3, b),
                    _ => return Err("empty chart or incomplete market row"),
                };
                if data.len() + 5 + bytes.len() + settings.len() > REQUEST_LIMIT {
                    return Err("input does not fit in one Wide object");
                }
                data.push(kind);
                data.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                data.extend_from_slice(bytes);
            }
        }
        BacktestInput::Reuse(previous) => {
            data.push(1);
            data.extend_from_slice(&previous.0);
        }
        BacktestInput::Report(uid) => {
            data.push(2);
            data.extend_from_slice(&uid.to_le_bytes());
        }
    }
    if data.len() + settings.len() > REQUEST_LIMIT {
        return Err("input does not fit in one Wide object");
    }
    data.extend_from_slice(settings);
    Ok(data)
}

// Empty market name and market list. The last four header bytes are ParamsSize.
const ENGINE_HEADER: usize = 22;
const REQUEST_LIMIT: usize = ENGINE_HEADER + 18 + BACKTEST_MAX_DATA;

pub(crate) fn request(id: BacktestId, op: u8) -> Vec<u8> {
    let mut req = build_engine_request(EngineMethod::Backtest, "", &[]);
    debug_assert_eq!(req.len(), ENGINE_HEADER);
    req[0] = 7;
    req.extend_from_slice(&[1, op]);
    req.extend_from_slice(&id.0);
    req
}

pub(crate) fn finish(req: &mut [u8]) {
    let size = (req.len() - ENGINE_HEADER) as i32;
    req[ENGINE_HEADER - 4..ENGINE_HEADER].copy_from_slice(&size.to_le_bytes());
}

fn response_body(response: EngineResponse) -> Result<Vec<u8>, BacktestError> {
    if response.method != EngineMethod::Backtest {
        return Err(BacktestError::InvalidResponse);
    }
    if !response.success {
        return Err(BacktestError::Core { code: response.error_code, message: response.error_msg });
    }
    Ok(response.data)
}

pub(crate) fn parse_state(data: Vec<u8>) -> Option<BacktestState> {
    match data.as_slice() {
        [0, lo, hi] => {
            let value = u16::from_le_bytes([*lo, *hi]);
            (value < 10_000).then_some(BacktestState::Running(value))
        }
        [1, ..] => {
            let mut pos = 1;
            let mut sections = [0..0, 0..0, 0..0];
            for section in &mut sections {
                let size = read_u32(&data, &mut pos)? as usize;
                let end = pos.checked_add(size)?;
                *section = pos..end;
                pos = end;
            }
            (pos == data.len() && !sections[0].is_empty())
                .then_some(BacktestState::Complete(BacktestResult { data, sections }))
        }
        [2] => Some(BacktestState::Cancelled),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_history_in_order_without_splitting() {
        let id = BacktestId::random();
        let rows = [37; 16];
        let sources = [BacktestSource::Trades(&rows), BacktestSource::Bin(b"raw")];
        let data = start(id, BacktestInput::Sources(&sources), &[42]).unwrap();
        let mut expected = vec![0, 2, 0, 2, 16, 0, 0, 0];
        expected.extend_from_slice(&rows);
        expected.extend_from_slice(&[1, 3, 0, 0, 0, b'r', b'a', b'w', 42]);
        assert_eq!(&data[ENGINE_HEADER + 18..], expected);
        assert!(start(id, BacktestInput::Sources(&[BacktestSource::Trades(&rows[..15])]), &[1]).is_err());
        assert!(start(id, BacktestInput::Sources(&[BacktestSource::Bin(&vec![0; BACKTEST_MAX_DATA])]), &[1]).is_err());
        assert!(BacktestId::from_bytes([0; 16]).is_none());
    }

    #[test]
    fn progress_cancellation_and_complete_result() {
        assert_eq!(parse_state(vec![0, 0, 0]), Some(BacktestState::Running(0)));
        assert_eq!(parse_state(vec![2]), Some(BacktestState::Cancelled));
        assert!(parse_state(vec![0, 16, 39]).is_none());
        let mut reply = vec![1, 1, 0, 0, 0, 99, 0, 0, 0, 0, 1, 0, 0, 0, 66];
        let Some(BacktestState::Complete(result)) = parse_state(reply.clone()) else { panic!() };
        assert_eq!(result.summary(), &[99]);
        assert!(result.deals().is_empty());
        assert_eq!(result.annotations(), &[66]);
        reply.push(0);
        assert!(parse_state(reply.clone()).is_none());
        reply.truncate(14);
        assert!(parse_state(reply).is_none());
    }
}

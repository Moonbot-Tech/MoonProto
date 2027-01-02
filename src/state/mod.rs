//! Read models maintained by `EventDispatcher`.
//!
//! Each MoonProto channel has a matching state module:
//! - `Orders` for trade-command state.
//! - `Strats` for strategy snapshots and updates.
//! - `Balances` for account and per-market balances.
//! - `Account` for account-mode/API-expiration refresh state.
//! - `Markets` for Engine API market list, indexes, prices, and tags.
//! - `OrderBooks` for snapshots, diffs, and reordering caches.
//! - `Trades` for stream packets and automatic gap recovery.
//! - `Settings` for settings snapshots and UI control events.
//!
//! Normal applications read these models through immutable `MoonClient`
//! snapshots. Custom runtimes can read them through `EventDispatcher` getters.
//! The per-channel guides live in `moonproto/docs/<channel>.md`.

pub(crate) mod account;
pub(crate) mod balances;
pub(crate) mod order_lines;
pub(crate) mod report_chart;
pub use report_chart::{ReportChart, ReportChartSections, ReportChartTicket, ReportChartError,
    ReportChartOrderLines, ReportChartOrder, ReportChartFigure, ReportChartPrice, ReportChartPrices};
pub use order_lines::{OrderLine, OrderLinePoint, OrderLineSegment, OrderLinesEvent, OrderLinesTicket};
pub(crate) mod chart_ui;
pub(crate) mod coin_card_candles;
pub(crate) mod epoch;
pub(crate) mod eps;
pub(crate) mod history;
pub(crate) mod history_store;
pub(crate) mod history_worker;
pub(crate) mod kernel_health;
pub(crate) mod markets;
mod memory_warmup;
mod moon_streamer;
pub use moon_streamer::{MoonStreamerDistribution, MoonStreamerListenerStatus, MoonStreamerPacketStatus, MoonStreamerReceiver,
    MoonStreamerSource, MoonStreamerState};
pub(crate) mod news;
pub(crate) mod order_books;
pub(crate) mod orders;
mod problems;
mod telegram;
mod services;
pub(crate) mod test_updates;
pub use test_updates::{CoreTestUpdateState, CoreTestUpdateStatus, CoreTestVersion};
pub use services::*;
pub(crate) mod report;
mod report_traces;
pub(crate) mod seq_ring;
pub(crate) mod settings;
pub(crate) mod strats;
pub(crate) mod strategy_history;
pub use strategy_history::{StrategyHistory, StrategyHistoryChange, StrategyHistoryEdit, StrategyHistoryError, StrategyHistoryTicket};
pub(crate) mod trades;
pub(crate) mod transfer_assets;

pub use account::{AccountEvent, AccountState};
pub use balances::{AccountTotals, BalanceEvent, BalancesState, GlobalBalance};
pub use chart_ui::{
    ChartAlertEvent, ChartAlertObject, ChartAlertsState, ChartTextSnapshot, ChartTextState,
};
pub(crate) use coin_card_candles::LiveCandleApply;
pub use coin_card_candles::{CoinCardCandlesEvent, CoinCardCandlesState};
pub use history::{
    hl_address_color, hl_address_hex, Candle5mRow, CandleVolumeSnapshot,
    CandlesSnapshotApplySummary, CandlesSnapshotEvent, DerivedDeltaSnapshot, LastPricePoint,
    MMOrderCompanionData, MMOrderHistoryRow, MarkPricePoint, MarketDerivedSnapshot,
    MarketHistoryApplySummary, MarketHistoryCounts, MarketHistoryEvent, MarketHistoryTicket,
    MiniCandle, RollingTradeVolumeSnapshot, TradeHistoryRow, TradeVolumeTotals,
};
pub(crate) use history_store::TradeStorageScope;
pub use history_store::{MarketHistoryConfig, MarketHistoryReaders, MarketHistorySizing};
pub(crate) use history_worker::{
    MarketHistoryCandlesSnapshot, MarketHistoryHandle, MarketHistoryLastPriceBatch,
    MarketHistoryLastPriceInput, MarketHistoryMMOrderInput, MarketHistoryStreamBatch,
    MarketHistoryStreamSection, MarketHistoryStreamSectionKind, MarketHistoryTradeInput,
    MarketHistoryWorker,
};
pub use kernel_health::KernelHealth;
#[cfg(feature = "diagnostics")]
#[doc(hidden)]
pub use markets::MarketsListApplyTiming;
pub use markets::{
    BaseCurrencyPrice, MarketBalancePosition, MarketDeltaState, MarketGlobalDeltas, MarketHandle,
    MarketPrice, MarketSessionProfit, MarketStats, MarketTradeState, MarketsEvent, MarketsState,
};
pub use news::{NewsEvent, NewsState, NEWS_HISTORY_CAPACITY};
pub(crate) use order_books::OrderBookControl;
pub use order_books::{
    OrderBookEvent, OrderBookKind, OrderBookLevel, OrderBookReadGuard, OrderBookSnapshot,
    OrderBooks, TopOfBook,
};
#[cfg(any(test, feature = "diagnostics"))]
#[doc(hidden)]
pub use orders::ApplyResult;
pub use orders::{
    MarketPositionProtection, Order, OrderEvent, OrderGuard, OrderTraceChartPoint, OrderTraceLine, Orders,
    ParkedOrder, PositionProtectionSide, SellReason,
};
pub(crate) use orders::{OrderRepair, OrderState};
pub use orders::{StopLossOutcome, StopLossResult, StopLossTicket};
pub use problems::{KernelProblem, ProblemCategory, ProblemsState};
pub use telegram::{
    TelegramActiveProxy, TelegramAuthDetails, TelegramCodeType, TelegramError,
    TelegramLoginMode, TelegramProxy, TelegramServiceState, TelegramState,
};
pub use report::{
    ReportAliveMapComplete, ReportAliveMapOutcome, ReportAliveMapTicket, ReportEvent,
    ReportFieldKind, ReportFieldValue, ReportHistoryDepth, ReportRecIdRange, ReportRow,
    ReportRowsDeleted, ReportSchema, ReportSchemaField, ReportSyncCheckpoint, ReportSyncComplete,
    ReportSyncPage, ReportSyncRequest, ReportSyncTicket, ReportValue,
};
pub(crate) use report::{
    ReportAliveMapRequest, ReportControl, ReportPageApplyAction, ReportReplicationState,
};
pub use report_traces::{ReportTrace, ReportTracePoint, ReportTraceTicket};
#[cfg(feature = "diagnostics")]
#[doc(hidden)]
pub use seq_ring::SeqRingMemoryResidency;
#[cfg(test)]
pub(crate) use seq_ring::SeqRingWriter;
pub use seq_ring::{
    PriceRange, QtySum, SeqRingBounds, SeqRingCursor, SeqRingDrainMeta, SeqRingPriceRow,
    SeqRingQtyRow, SeqRingReadMeta, SeqRingReadView, SeqRingReader, SeqRingRow, SeqRingTimedRow, TradeBar, TradeBarInterval,
};
pub use settings::{SettingsEvent, SettingsState};
pub use strats::{StratEvent, StrategySchemaId, StrategyEdit, StrategyEditStatus, StrategyInfo, StrategyResolution, StrategyResolutionKind, StratsState};
pub use trades::TradesEvent;
pub(crate) use trades::{
    iter_trades_resend_response, TradesPacketEffect, TradesPacketEffects, TradesState,
};
pub use transfer_assets::{ExchangeKind, TransferAssetsEvent, TransferAssetsState};

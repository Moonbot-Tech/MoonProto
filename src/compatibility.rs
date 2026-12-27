/// Core requirements of this SDK build, independent of any connected client.
#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct CoreCompatibility {
    /// Minimum MoonBot version and build for the SDK's complete feature set.
    /// Individual features can still have platform or exchange requirements.
    pub minimum_core_version: &'static str,
    /// What needs that core version and how older compatible cores behave.
    pub comment: &'static str,
}

/// Return the core requirements compiled into this SDK.
///
/// This is descriptive metadata, not a connection gate or live feature detection.
/// Use [`crate::MoonClient::server_info`] to read the connected core's version.
///
/// ```
/// let compatibility = moonproto::core_compatibility();
/// println!("Minimum core: {}", compatibility.minimum_core_version);
/// println!("{}", compatibility.comment);
/// ```
pub const fn core_compatibility() -> CoreCompatibility {
    CoreCompatibility {
        minimum_core_version: "7.77 A6",
        comment: "7.77 A6 reports Portfolio Margin in Binance USD-M account metadata when built with PM support. \
                  When the core omits the mode, binance_portfolio_margin is None. \
                  7.77 A4 lets terminals read and change the core's Telegram message prefix and command address. \
                  Earlier builds omit TelegramState.bot_name. \
                  7.77 A2 reports Binance Futures wallet scope and shared USD balances. \
                  Without this information the scope is Unknown and trading balances remain available. \
                  Remote backtests require a core build that advertises backtest support and has MoonBacktest installed. \
                  7.77 A1 adds completed Hyperliquid heat map groups and takers to optional core chart requests. \
                  7.74 F6 checks the selected report database when hiding or restoring rows. \
                  Update both sides for these actions. Earlier compatible cores can still serve report data. \
                  F6 preserves slashes and double quotes in strategy folder names. \
                  F6 also acknowledges strategy Start and Stop by request UID, even for an unchanged running set. \
                  7.74 F4 reports Linux disk activity and root filesystem usage through snapshot().kernel_health(). \
                  Both readings retain the latest sample between reports; None means no measurement and Some(0) is a valid zero. \
                  7.73 N12 reports the IDs of actually running strategies through snapshot().strats().active_strategy_ids(), independently of checkbox selection. \
                  N12 also adds reports().request_chart() for selected typed sections of a saved trade chart. \
                  7.73 N11 adds strategies().request_history() for saved core-side strategy edits, including edits made while clients were offline. \
                  The result reports when recording began. N11 also confirms orders().set_stop_loss() by its exact action ID and returns the core's previous settings. \
                  N11 adds settings().set_spot_currency() and server_info().spot_currencies; all clients automatically initialize fresh market state after a currency or DEX change. \
                  7.73 N10 adds settings().request_core_restart() for Windows and Linux systemd cores, \
                  and records the stable application ID and comment supplied through ClientConfig::with_application(). \
                  Updated 7.73 N9 cores provide the configured public exchange API key in server_info().api_key, refreshed with server identity. \
                  7.73 N8 discovers the latest published test build for the core's platform and supports settings().check_test_update(). \
                  N8 also supports markets().expand_compact(): add checked strategy whitelist markets without restarting the core. \
                  7.73 N7 adds settings().set_extreme_memory_mode() for Linux systemd cores; changing the mode saves it and restarts the service. \
                  7.73 N6 adds history().request_server_chart() for manual downloads from ChartServer. \
                  N6 also correlates addressed core-update replies and retained download/preparation/closing/failure progress by request UID. \
                  N6 reports Info, Warning and Error severity on server log events through the existing log subscription. \
                  N6 also reports extreme RAM savings mode in kernel health. \
                  Ordinary chart loading still reads the core's retained archive. \
                  7.73 N5 is required for full candle snapshots, market chart archives and order-line snapshots through Wide transfers. \
                  New fragments of the requested response extend its wait; local parsing and history application do not restart the download. \
                  Earlier compatible cores can still connect and receive core-update commands, but do not answer these new data requests. \
                  7.73 N4 adds on-demand snapshots of existing order lines for one or all core markets: main segments, confirmed moves and temporary endpoints. \
                  Linux builds also provide saved Ubuntu update status and host-wide maintenance controls. \
                  7.73 N2 adds cancel_buys_on_exit and manual entry-price correction notices. \
                  Older cores do not act on the exit setting or send these notices. \
                  N2 adds orders().force_cancel() for a selected active order; older cores ignore this request. \
                  Updated N2 builds also reject older/repeated strategy start/stop intents by action ID; \
                  earlier N2 and older compatible cores ignore that tail and use arrival order. \
                  N2 also adds Moon Streamer source selection, independent reception/distribution controls, \
                  reconnect, diagnostics, subscriber details and save-result replies. Older cores omit \
                  runtime_state.moon_streamer; N1 retains settings().set_moon_stream_enabled() without a save receipt. \
                  7.73 N1 adds the Moon Streamer switch and its configured state, \
                  and cancel_all_exchange_buys() for exchange-wide entry-order cancellation. \
                  Older compatible cores ignore these commands and report moon_stream_enabled as None. \
                  7.72 L8 adds reporting/privacy controls and core-wide cancellation of BUY/pending orders. \
                  Older compatible cores ignore reporting edits; cancel_all_buys still cancels entries known to the client. \
                  7.72 L7 adds manual core-authoritative strategy snapshots without reconnecting. \
                  Update older cores before using that request; older Linux builds may crash on unknown Engine requests. \
                  7.72 L6 with service-settings support adds outgoing Telegram settings and watchdog control, \
                  as well as the prepared release version in core runtime state. \
                  Earlier builds omit settings_supported and watchdog state; hide mutation controls there. \
                  L5 supports startup-state recovery but does not report prepared releases. \
                  Older cores using a compatible protocol still connect, but may reach Ready \
                  with initial runtime, license, profit, Hyperliquid allowance or \
                  strategy-running states missing after packet loss.",
    }
}

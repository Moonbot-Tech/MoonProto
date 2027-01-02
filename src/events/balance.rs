//! Active `MPC_Balance` dispatch.
//!
//! Mirrors Delphi balance/arb receive routing: parse subcommand, apply balances
//! against known markets, and expose compact arbitrage payload only for known
//! market indexes.

use super::{ActiveAction, ArbEvent, Event, EventDispatcher};
use crate::commands::arb::{parse_arb_payload_compact, parse_arb_prices, ArbPayload};
use crate::commands::balance::{parse_balance, parse_balance_digest, parse_market_session_profits};
use crate::protocol::Command;
use crate::state::epoch::epoch_is_ok;

impl EventDispatcher {
    pub(crate) fn invalidate_balance_confirmation(&mut self) {
        if self.balances.last_confirmed_at.is_some() || self.balances.repair_pending {
            self.balances.clear_confirmation();
            self.balance_status_changed = true;
        }
    }

    fn request_session_profits(&mut self, now_ms: i64, actions: &mut Vec<ActiveAction>) {
        if self.markets.request_session_profits(now_ms) {
            actions.push(ActiveAction::RequestSessionProfits);
        }
    }

    pub(super) fn client_new_data_balance(
        &mut self,
        payload: &[u8],
        now_ms: i64,
        now_time_days: Option<f64>,
        out: &mut Vec<Event>,
        actions: &mut Vec<ActiveAction>,
    ) {
        if payload.len() < 11 {
            Self::push_parse_failed(out, Command::Balance, payload);
            return;
        }
        let sub_cmd_id = payload[0];
        let ver = u16::from_le_bytes([payload[1], payload[2]]);
        if ver > crate::commands::registry::CURRENT_PROTO_CMD_VER {
            return;
        }
        let body = &payload[11..];
        match sub_cmd_id {
            0 | 1 | 2 | 5 => {}
            3 | 4 => match parse_balance(sub_cmd_id, body) {
                Some(upd) => {
                    // Single Delphi-parity apply: per-market into live markets.
                    if let Some(ev) = self.markets.apply_balance_update(&upd) {
                        // Account total PnL recomputed from the just-updated markets
                        // (Delphi `RecalcTotalPnl`), then account globals applied.
                        let total_pnl = self.markets.sum_btc_total_profit();
                        self.balances.apply_global(&upd, total_pnl);
                        out.push(Event::Balance(ev));
                    }
                }
                None => Self::push_parse_failed(out, Command::Balance, payload),
            },
            6 => match parse_arb_prices(payload) {
                Some(arb) => {
                    if let Some(parsed) = parse_arb_payload_compact(arb.payload) {
                        let wanted = self
                            .settings
                            .client_settings
                            .as_ref()
                            .map(|settings| &settings.arb_config.wanted);
                        let summary = self.markets.apply_arb_payload(
                            &parsed,
                            wanted,
                            now_time_days.unwrap_or_default(),
                        );
                        out.push(match &parsed {
                            ArbPayload::Price { version, .. } => {
                                #[cfg(not(any(test, feature = "diagnostics")))]
                                let _ = version;
                                Event::Arb(ArbEvent::PricesApplied {
                                    #[cfg(any(test, feature = "diagnostics"))]
                                    uid: arb.uid,
                                    #[cfg(any(test, feature = "diagnostics"))]
                                    version: *version,
                                    market_blocks: summary.market_blocks,
                                    price_items: summary.price_items,
                                    applied_prices: summary.applied_prices,
                                })
                            }
                            ArbPayload::Isolation { version, .. } => {
                                #[cfg(not(any(test, feature = "diagnostics")))]
                                let _ = version;
                                Event::Arb(ArbEvent::IsolationApplied {
                                    #[cfg(any(test, feature = "diagnostics"))]
                                    uid: arb.uid,
                                    #[cfg(any(test, feature = "diagnostics"))]
                                    version: *version,
                                    entries: summary.isolation_entries,
                                    applied_entries: summary.applied_isolation_entries,
                                })
                            }
                        });
                    }
                }
                None => Self::push_parse_failed(out, Command::Balance, payload),
            },
            7 | 9 => match parse_market_session_profits(body) {
                Some(upd) => match self.markets.apply_session_profit_state(
                    &upd, sub_cmd_id == 7, self.last_known_server_token,
                ) {
                    Ok(Some(ev)) => out.push(Event::Balance(ev)),
                    Ok(None) => {}
                    Err(()) => self.request_session_profits(now_ms, actions),
                },
                None => Self::push_parse_failed(out, Command::Balance, payload),
            },
            8 => {
                let (epoch, digest, session_epoch, account_totals) = parse_balance_digest(body);
                // Check session repair before the independent balance-epoch gate.
                if session_epoch.is_some_and(|epoch| {
                    self.markets.session_profits_need_snapshot(epoch, self.last_known_server_token)
                }) {
                    self.request_session_profits(now_ms, actions);
                }
                if !epoch_is_ok(self.balances.last_epoch, epoch) {
                    return;
                }
                self.balances.last_epoch = epoch;
                let mine = self
                    .markets
                    .balance_digest(self.balances.global.balance_hash());
                let totals_differ = self.balances.account_totals != account_totals;
                if mine != digest || totals_differ {
                    self.balance_status_changed |= !self.balances.repair_pending;
                    self.balances.repair_pending = true;
                    log::info!(target: "moonproto::balance",
                        "Balance mismatch (core {digest:016x}, local {mine:016x}, totals differ={totals_differ}), requesting full snapshot");
                    actions.push(ActiveAction::BalanceDigest { digest: mine });
                } else {
                    self.balances.confirm();
                    self.balance_status_changed = true;
                }
            }
            _ => {}
        }
    }
}

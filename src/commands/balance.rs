//! Balance rows and low-level balance command helpers.
//!
//! Regular applications read live position, liquidation, leverage, and wallet
//! values from retained Active Lib state. The parser/builder functions in this
//! module are byte-exact protocol tools kept inside the crate for diagnostics
//! and tests, not terminal-facing data models.
use super::registry::{read_string, CURRENT_PROTO_CMD_VER};
use crate::commands::market::PositionType;
use crate::commands::trade::OrderType;
use crate::state::AccountTotals;

const BALANCE_ITEM_MIN_WIRE_SIZE: usize = 2 + 8 + 4;

/// One market's decoded balance row.
///
/// Normal chart/order UI should read the active values from `Market`; this row
/// remains useful for account tables, diagnostics, and full balance snapshots.
#[derive(Debug, Clone, Default)]
pub(crate) struct BalanceItem {
    pub market_name: String,
    pub balance_hash: u64,

    pub initial_balance: f64,
    pub locked_balance: f64,

    pub pos_size: f64,
    pub pos_price: f64,
    pub liq_price: f64,
    pub pos_dir: OrderType,

    pub long_pos_size: f64,
    pub long_pos_price: f64,
    pub long_liq_price: f64,
    pub long_position_type: PositionType,

    pub short_pos_size: f64,
    pub short_pos_price: f64,
    pub short_liq_price: f64,
    pub short_position_type: PositionType,

    pub asset_balance: f64,
    pub asset_balance_full: f64,

    pub total_profit_b: f64,
    pub total_profit_l: f64,
    pub total_profit_s: f64,

    pub max_value: f64,

    pub leverage_x: i32,
    pub position_type: PositionType,
}

/// Balance update payload.
///
/// `cmd_id=2` has the same item layout as a full snapshot, but the Delphi
/// client parses the object and then ignores it in `ProcessBalanceCommand`.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub(crate) struct BalanceUpdate {
    pub cmd_id: u8, // 002=base ignored by client, 003=full, 004=incremental
    pub epoch: u16,
    pub global_changed: bool, // only for incremental (004)
    pub btc_balance_total: f64,
    pub btc_balance_locked: f64,
    pub btc_balance_full: f64,
    pub special_coin_balance: f64,
    pub account_totals: AccountTotals,
    pub items: Vec<BalanceItem>,
}

/// One absolute per-market session-profit value, including zero in updates.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct MarketSessionProfitItem {
    pub market_index: u16,
    pub session_profit: f64,
}

/// Full sparse snapshot or changed absolute values, depending on command kind.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct MarketSessionProfitUpdate {
    pub epoch: u16,
    pub items: Vec<MarketSessionProfitItem>,
}

// =============================================================================
//  Builders (C → S)
// =============================================================================

/// CmdId=5 `TRequestBalanceRefresh` (MoonProtoBalanceStruct.pas:191).
///
/// Requests the server to resend the current balance snapshot. The body is
/// empty; only the command envelope is sent (CmdId + ver + uid).
///
/// Priority = `MPS_High`, encrypted = true, max_retries = 3.
#[doc(hidden)]
pub(crate) fn build_request_balance_refresh(uid: u64) -> Vec<u8> {
    const CMD_REQUEST_BALANCE_REFRESH: u8 = 5;
    let mut out = Vec::with_capacity(11);
    out.push(CMD_REQUEST_BALANCE_REFRESH);
    out.extend_from_slice(&CURRENT_PROTO_CMD_VER.to_le_bytes());
    out.extend_from_slice(&uid.to_le_bytes());
    out
}

/// Request the current session-profit snapshot without refreshing balances.
pub(crate) fn build_request_session_profits(uid: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(11);
    out.push(10);
    out.extend_from_slice(&CURRENT_PROTO_CMD_VER.to_le_bytes());
    out.extend_from_slice(&uid.to_le_bytes());
    out
}

/// Balance CmdId=8: the client requests repair without an exchange refresh.
pub(crate) fn build_balance_digest(uid: u64, epoch: u16, digest: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(23);
    out.push(8);
    out.extend_from_slice(&CURRENT_PROTO_CMD_VER.to_le_bytes());
    out.extend_from_slice(&uid.to_le_bytes());
    out.extend_from_slice(&epoch.to_le_bytes());
    out.extend_from_slice(&digest.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes()); // Client repair carries no server session epoch.
    out
}

// The optional tail follows all market rows, or the complete session epoch in a digest.
fn read_account_totals(data: &[u8]) -> AccountTotals {
    match data {
        [1, ..] => AccountTotals::Currency,
        [2, amounts @ ..] if amounts.len() >= 16 => AccountTotals::SharedUsd {
            available_usd: f64::from_le_bytes(amounts[..8].try_into().unwrap()),
            wallet_usd: f64::from_le_bytes(amounts[8..16].try_into().unwrap()),
        },
        _ => AccountTotals::Unknown,
    }
}

pub(crate) fn parse_balance_digest(data: &[u8]) -> (u16, u64, Option<u16>, AccountTotals) {
    let mut pos = 0;
    let epoch = read_u16_zero_tail(data, &mut pos);
    let digest = read_u64_zero_tail(data, &mut pos);
    if data.len() - pos < 2 {
        return (epoch, digest, None, AccountTotals::Unknown);
    }
    let session_epoch = read_u16_zero_tail(data, &mut pos);
    (epoch, digest, Some(session_epoch), read_account_totals(&data[pos..]))
}

// =============================================================================
//  Parsers (S → C)
// =============================================================================

/// Parse balance command payload (after command header CmdId+ver+UID stripped).
/// cmd_id determines the wire format (002/003 vs 004); state application is
/// only defined by Delphi for 003/004.
#[doc(hidden)]
pub(crate) fn parse_balance(cmd_id: u8, data: &[u8]) -> Option<BalanceUpdate> {
    let mut pos = 0usize;

    // Delphi reads fixed fields with TStream.Read into zero-initialized object
    // fields. Short reads keep the unread tail zero and do not raise.
    let epoch = read_u16_zero_tail(data, &mut pos);

    let mut result = BalanceUpdate {
        cmd_id,
        epoch,
        global_changed: cmd_id == 4 && read_bool_zero_tail(data, &mut pos),
        btc_balance_total: 0.0,
        btc_balance_locked: 0.0,
        btc_balance_full: 0.0,
        special_coin_balance: 0.0,
        account_totals: AccountTotals::Unknown,
        items: Vec::new(),
    };

    let has_globals = cmd_id != 4 || result.global_changed;
    if has_globals {
        result.btc_balance_total = read_f64_zero_tail(data, &mut pos);
        result.btc_balance_locked = read_f64_zero_tail(data, &mut pos);
        result.btc_balance_full = read_f64_zero_tail(data, &mut pos);
        result.special_coin_balance = read_f64_zero_tail(data, &mut pos);
    }

    let count_raw = read_i32_zero_tail(data, &mut pos);
    if count_raw > 0 {
        let count = count_raw as usize;
        // Only the final row may have zero-tailed fixed fields.
        let min_wire = (count - 1).checked_mul(BALANCE_ITEM_MIN_WIRE_SIZE)?.checked_add(2)?;
        if data.len().saturating_sub(pos) < min_wire {
            log::warn!(target: "moonproto::balance", "Balance row count {count} exceeds payload envelope");
            return None;
        }
        result.items.try_reserve_exact(count).ok()?;
        for _ in 0..count {
            result.items.push(read_balance_item(data, &mut pos)?);
        }
    }
    if has_globals {
        result.account_totals = read_account_totals(&data[pos..]);
    }
    Some(result)
}

/// Parse a full session snapshot or incremental update (same row layout).
///
/// `data` starts after the common command header and contains:
/// `epoch:u16 + count:i32 + count * (market_index:u16 + profit:f64)`.
pub(crate) fn parse_market_session_profits(data: &[u8]) -> Option<MarketSessionProfitUpdate> {
    const HEADER_SIZE: usize = 2 + 4;
    const ROW_SIZE: usize = 2 + 8;

    if data.len() < HEADER_SIZE {
        return None;
    }

    let epoch = u16::from_le_bytes(data[0..2].try_into().ok()?);
    let count = i32::from_le_bytes(data[2..6].try_into().ok()?);
    if count < 0 {
        return None;
    }
    let count = count as usize;
    let rows_len = count.checked_mul(ROW_SIZE)?;
    if rows_len > data.len() - HEADER_SIZE {
        return None;
    }

    let mut items = Vec::new();
    items.try_reserve_exact(count).ok()?;
    let mut pos = HEADER_SIZE;
    for _ in 0..count {
        let market_index = u16::from_le_bytes(data[pos..pos + 2].try_into().ok()?);
        pos += 2;
        let session_profit = f64::from_le_bytes(data[pos..pos + 8].try_into().ok()?);
        pos += 8;
        items.push(MarketSessionProfitItem {
            market_index,
            session_profit,
        });
    }

    Some(MarketSessionProfitUpdate { epoch, items })
}

/// Read one TBalanceItem from data at position.
fn read_balance_item(data: &[u8], pos: &mut usize) -> Option<BalanceItem> {
    let market_name = read_string(data, pos)?;

    let balance_hash = read_u64_zero_tail(data, pos);
    let flags = read_u32_zero_tail(data, pos);

    let mut item = BalanceItem {
        market_name,
        balance_hash,
        ..Default::default()
    };
    item.leverage_x = 1; // default for leverage

    // Read fields by bitmask — order MUST match Delphi exactly (22 fields)
    let mut bit = 0u32;

    item.initial_balance = read_flagged_f64(data, pos, flags, &mut bit);
    item.locked_balance = read_flagged_f64(data, pos, flags, &mut bit);
    item.pos_size = read_flagged_f64(data, pos, flags, &mut bit);
    item.pos_price = read_flagged_f64(data, pos, flags, &mut bit);
    item.liq_price = read_flagged_f64(data, pos, flags, &mut bit);
    item.pos_dir = OrderType::from_byte(read_flagged_u8(data, pos, flags, &mut bit, 0));
    item.long_pos_size = read_flagged_f64(data, pos, flags, &mut bit);
    item.long_pos_price = read_flagged_f64(data, pos, flags, &mut bit);
    item.long_liq_price = read_flagged_f64(data, pos, flags, &mut bit);
    item.long_position_type =
        PositionType::from_byte(read_flagged_u8(data, pos, flags, &mut bit, 0));
    item.short_pos_size = read_flagged_f64(data, pos, flags, &mut bit);
    item.short_pos_price = read_flagged_f64(data, pos, flags, &mut bit);
    item.short_liq_price = read_flagged_f64(data, pos, flags, &mut bit);
    item.short_position_type =
        PositionType::from_byte(read_flagged_u8(data, pos, flags, &mut bit, 0));
    item.asset_balance = read_flagged_f64(data, pos, flags, &mut bit);
    item.asset_balance_full = read_flagged_f64(data, pos, flags, &mut bit);
    item.total_profit_b = read_flagged_f64(data, pos, flags, &mut bit);
    item.total_profit_l = read_flagged_f64(data, pos, flags, &mut bit);
    item.total_profit_s = read_flagged_f64(data, pos, flags, &mut bit);
    item.max_value = read_flagged_f64(data, pos, flags, &mut bit);
    item.leverage_x = read_flagged_i32(data, pos, flags, &mut bit, 1);
    item.position_type = PositionType::from_byte(read_flagged_u8(data, pos, flags, &mut bit, 0));

    Some(item)
}

fn read_flagged_f64(data: &[u8], pos: &mut usize, flags: u32, bit: &mut u32) -> f64 {
    let present = (flags & (1 << *bit)) != 0;
    *bit += 1;
    if present {
        read_f64_zero_tail(data, pos)
    } else {
        0.0
    }
}

fn read_flagged_i32(data: &[u8], pos: &mut usize, flags: u32, bit: &mut u32, default: i32) -> i32 {
    let present = (flags & (1 << *bit)) != 0;
    *bit += 1;
    if present {
        read_i32_zero_tail(data, pos)
    } else {
        default
    }
}

fn read_zero_tail<const N: usize>(data: &[u8], pos: &mut usize) -> [u8; N] {
    let mut out = [0u8; N];
    let available = data.len().saturating_sub(*pos).min(N);
    if available > 0 {
        out[..available].copy_from_slice(&data[*pos..*pos + available]);
        *pos += available;
    }
    out
}

fn read_bool_zero_tail(data: &[u8], pos: &mut usize) -> bool {
    read_zero_tail::<1>(data, pos)[0] != 0
}

fn read_u16_zero_tail(data: &[u8], pos: &mut usize) -> u16 {
    u16::from_le_bytes(read_zero_tail::<2>(data, pos))
}

fn read_u32_zero_tail(data: &[u8], pos: &mut usize) -> u32 {
    u32::from_le_bytes(read_zero_tail::<4>(data, pos))
}

fn read_u64_zero_tail(data: &[u8], pos: &mut usize) -> u64 {
    u64::from_le_bytes(read_zero_tail::<8>(data, pos))
}

fn read_i32_zero_tail(data: &[u8], pos: &mut usize) -> i32 {
    i32::from_le_bytes(read_zero_tail::<4>(data, pos))
}

fn read_f64_zero_tail(data: &[u8], pos: &mut usize) -> f64 {
    f64::from_le_bytes(read_zero_tail::<8>(data, pos))
}

fn read_flagged_u8(data: &[u8], pos: &mut usize, flags: u32, bit: &mut u32, default: u8) -> u8 {
    let present = (flags & (1 << *bit)) != 0;
    *bit += 1;
    if present {
        read_zero_tail::<1>(data, pos)[0]
    } else {
        default
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn full_balance_payload_with_count(count: i32, item_bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&7u16.to_le_bytes());
        for v in [1.0_f64, 2.0, 3.0, 4.0] {
            out.extend_from_slice(&v.to_le_bytes());
        }
        out.extend_from_slice(&count.to_le_bytes());
        out.extend_from_slice(item_bytes);
        out
    }

    fn zero_flags_item(name: &str, hash: u64) -> Vec<u8> {
        let mut out = Vec::new();
        super::super::registry::write_string(&mut out, name);
        out.extend_from_slice(&hash.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out
    }

    #[test]
    // parity: MoonBot MoonProtoBaseStruct.pas:TBaseCommand.Create/StoreToStream
    fn balance_refresh_uses_current_command_version() {
        let payload = build_request_balance_refresh(0x0102_0304_0506_0708);

        assert_eq!(payload[0], 5);
        assert_eq!(
            u16::from_le_bytes([payload[1], payload[2]]),
            CURRENT_PROTO_CMD_VER
        );
        assert_eq!(
            u64::from_le_bytes(payload[3..11].try_into().unwrap()),
            0x0102_0304_0506_0708
        );
    }

    #[test]
    fn balance_digest_wire_layout_and_short_reads() {
        let payload = build_balance_digest(0x0102_0304_0506_0708, 0x1122, 0x8899_AABB_CCDD_EEFF);
        assert_eq!(payload.len(), 23);
        assert_eq!(payload[0], 8);
        assert_eq!(payload[1..3], CURRENT_PROTO_CMD_VER.to_le_bytes());
        assert_eq!(payload[3..], [8, 7, 6, 5, 4, 3, 2, 1, 0x22, 0x11, 0xff, 0xee, 0xdd, 0xcc, 0xbb, 0xaa, 0x99, 0x88, 0, 0]);
        assert_eq!(parse_balance_digest(&payload[11..]), (0x1122, 0x8899_AABB_CCDD_EEFF, Some(0), AccountTotals::Unknown));
        assert_eq!(parse_balance_digest(&[]), (0, 0, None, AccountTotals::Unknown));
        assert_eq!(parse_balance_digest(&[0x22]), (0x22, 0, None, AccountTotals::Unknown));
        assert_eq!(parse_balance_digest(&[0x22, 0x11, 0xff, 0xee]), (0x1122, 0xeeff, None, AccountTotals::Unknown));
        // Old cores have no tail; an incomplete epoch is not accepted as present.
        assert_eq!(parse_balance_digest(&payload[11..21]).2, None);
        assert_eq!(parse_balance_digest(&payload[11..22]).2, None);
        let mut extended = payload[11..21].to_vec();
        extended.extend_from_slice(&[1, 2, 3]);
        assert_eq!(parse_balance_digest(&extended), (0x1122, 0x8899_AABB_CCDD_EEFF, Some(513), AccountTotals::Unknown));
        let request = build_request_session_profits(9);
        assert_eq!(request[0], 10);
        assert_eq!(request.len(), 11);
        assert_eq!(&request[3..], &9u64.to_le_bytes());
    }

    #[test]
    fn optional_wallet_tail_requires_a_complete_scope_and_both_usd_values() {
        let mut full = full_balance_payload_with_count(0, &[]);
        let base = full.len();
        full.push(2);
        full.extend_from_slice(&8f64.to_le_bytes());
        full.extend_from_slice(&10f64.to_le_bytes());
        for len in base..full.len() {
            assert_eq!(parse_balance(3, &full[..len]).unwrap().account_totals, AccountTotals::Unknown);
        }
        full.push(77);
        assert_eq!(parse_balance(3, &full).unwrap().account_totals,
            AccountTotals::SharedUsd { available_usd: 8., wallet_usd: 10. });
        full[base] = 99;
        assert_eq!(parse_balance(3, &full).unwrap().account_totals, AccountTotals::Unknown);

        let mut digest = build_balance_digest(1, 2, 3);
        digest[21] = 1;
        assert_eq!(parse_balance_digest(&digest[11..22]), (2, 3, None, AccountTotals::Unknown));
        digest.push(1);
        assert_eq!(parse_balance_digest(&digest[11..]), (2, 3, Some(1), AccountTotals::Currency));
    }

    #[test]
    fn balance_parser_accepts_more_than_u16_rows_when_the_payload_contains_them() {
        let count = u16::MAX as i32 + 2;
        let mut rows = Vec::new();
        for i in 0..count {
            rows.extend_from_slice(&zero_flags_item(&format!("MARKET{i}"), i as u64));
        }
        let payload = full_balance_payload_with_count(count, &rows);
        let parsed = parse_balance(3, &payload).unwrap();
        assert_eq!(parsed.items.len(), count as usize);
        assert_eq!(parsed.items.last().unwrap().balance_hash, 65536);
    }

    #[test]
    // parity: MoonBot MoonProtoBalanceStruct.pas:TBalanceItem.ReadFromStream
    fn balance_parser_rejects_truncated_next_item() {
        let item = zero_flags_item("BTCUSDT", 99);
        let payload = full_balance_payload_with_count(2, &item);

        assert!(parse_balance(3, &payload).is_none());
    }

    #[test]
    // parity: MoonBot MoonProtoBalanceStruct.pas:TBalanceItem.ReadFromStream
    fn balance_parser_zero_tails_short_fixed_fields() {
        let mut item = Vec::new();
        super::super::registry::write_string(&mut item, "BTCUSDT");
        // Short BalanceHash keeps present low bytes; Flags are absent and stay zero.
        item.extend_from_slice(&[0x34, 0x12]);

        let payload = full_balance_payload_with_count(1, &item);
        let parsed = parse_balance(3, &payload).unwrap();

        assert_eq!(parsed.items.len(), 1);
        assert_eq!(parsed.items[0].market_name, "BTCUSDT");
        assert_eq!(parsed.items[0].balance_hash, 0x1234);
        assert_eq!(parsed.items[0].leverage_x, 1);
    }

    #[test]
    fn balance_parser_zero_tails_present_flagged_field_and_consumes_tail() {
        let mut item = Vec::new();
        super::super::registry::write_string(&mut item, "BTCUSDT");
        item.extend_from_slice(&99u64.to_le_bytes());
        item.extend_from_slice(&1u32.to_le_bytes()); // InitialBalance present
        item.extend_from_slice(&[0x01, 0x02]); // short f64 payload

        let payload = full_balance_payload_with_count(1, &item);
        let parsed = parse_balance(3, &payload).unwrap();

        assert_eq!(parsed.items.len(), 1);
        assert_eq!(parsed.items[0].initial_balance.to_bits(), 0x0201);
    }

    #[test]
    // parity: MoonBot MoonProtoBalanceStruct.pas:TBalanceCommand.CreateFromStream (Count guard)
    fn balance_parser_negative_count_has_no_items() {
        let payload = full_balance_payload_with_count(-1, &[]);

        let parsed = parse_balance(3, &payload).unwrap();

        assert!(parsed.items.is_empty());
    }

    #[test]
    fn balance_parser_rejects_absurd_count_before_loop() {
        let payload = full_balance_payload_with_count(i32::MAX, &[]);

        assert!(parse_balance(3, &payload).is_none());
    }

    #[test]
    fn balance_parser_rejects_count_outside_payload_envelope() {
        let mut item = Vec::new();
        super::super::registry::write_string(&mut item, "");
        let payload = full_balance_payload_with_count(2, &item);

        assert!(parse_balance(3, &payload).is_none());
    }

    #[test]
    fn session_profit_parser_reads_full_sparse_snapshot() {
        let mut payload = Vec::new();
        payload.extend_from_slice(&9u16.to_le_bytes());
        payload.extend_from_slice(&2i32.to_le_bytes());
        payload.extend_from_slice(&3u16.to_le_bytes());
        payload.extend_from_slice(&12.5f64.to_le_bytes());
        payload.extend_from_slice(&7u16.to_le_bytes());
        payload.extend_from_slice(&(-4.25f64).to_le_bytes());

        let parsed = parse_market_session_profits(&payload).unwrap();

        assert_eq!(parsed.epoch, 9);
        assert_eq!(
            parsed.items,
            vec![
                MarketSessionProfitItem {
                    market_index: 3,
                    session_profit: 12.5,
                },
                MarketSessionProfitItem {
                    market_index: 7,
                    session_profit: -4.25,
                },
            ]
        );
    }

    #[test]
    fn session_profit_parser_accepts_empty_snapshot_and_trailing_bytes() {
        let mut payload = Vec::new();
        payload.extend_from_slice(&1u16.to_le_bytes());
        payload.extend_from_slice(&0i32.to_le_bytes());
        payload.extend_from_slice(&[0xAA, 0xBB]);

        let parsed = parse_market_session_profits(&payload).unwrap();

        assert_eq!(parsed.epoch, 1);
        assert!(parsed.items.is_empty());
    }

    #[test]
    fn session_profit_parser_rejects_negative_count_and_truncated_rows() {
        let mut negative = Vec::new();
        negative.extend_from_slice(&1u16.to_le_bytes());
        negative.extend_from_slice(&(-1i32).to_le_bytes());
        assert!(parse_market_session_profits(&negative).is_none());

        let mut truncated = Vec::new();
        truncated.extend_from_slice(&1u16.to_le_bytes());
        truncated.extend_from_slice(&1i32.to_le_bytes());
        truncated.extend_from_slice(&0u16.to_le_bytes());
        truncated.extend_from_slice(&[0; 7]);
        assert!(parse_market_session_profits(&truncated).is_none());
    }
}

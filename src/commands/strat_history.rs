//! Core strategy-edit history request and page codecs.

use super::registry::CURRENT_PROTO_CMD_VER;
use super::strict_read::{read_i64, read_u32, read_u8};

#[derive(Debug, Clone, Copy)]
pub(crate) struct HistoryRequest {
    pub uid: u64,
    pub strategy_id: u64,
    pub from_ms: i64,
    pub until_ms: i64,
    pub after_id: i64,
    pub offset: u32,
}

impl HistoryRequest {
    pub(crate) fn encode(self) -> Vec<u8> {
        let mut out = Vec::with_capacity(47);
        out.push(11);
        out.extend_from_slice(&CURRENT_PROTO_CMD_VER.to_le_bytes());
        out.extend_from_slice(&self.uid.to_le_bytes());
        out.extend_from_slice(&self.strategy_id.to_le_bytes());
        out.extend_from_slice(&self.from_ms.to_le_bytes());
        out.extend_from_slice(&self.until_ms.to_le_bytes());
        out.extend_from_slice(&self.after_id.to_le_bytes());
        out.extend_from_slice(&self.offset.to_le_bytes());
        out
    }
}

#[derive(Debug, Clone)]
pub struct HistoryPage {
    pub uid: u64,
    pub status: u8,
    pub since_ms: i64,
    pub edit_id: i64,
    pub at_ms: i64,
    pub total: u32,
    pub data: Vec<u8>,
}

impl HistoryPage {
    pub(crate) fn parse(uid: u64, data: &[u8]) -> Option<Self> {
        let mut pos = 0;
        let status = read_u8(data, &mut pos)?;
        let since_ms = read_i64(data, &mut pos)?;
        let edit_id = read_i64(data, &mut pos)?;
        let at_ms = read_i64(data, &mut pos)?;
        let total = read_u32(data, &mut pos)?;
        Some(Self { uid, status, since_ms, edit_id, at_ms, total, data: data[pos..].to_vec() })
    }
}

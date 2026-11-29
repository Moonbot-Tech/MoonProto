use super::{Ack, DataHeader, BLOCK_LIMIT, IDLE_MS, MAX_BLOCK_BYTES, WINDOW};

pub(super) struct Transfer {
    maps: [[u8; 32]; 2],
    pub base: usize,
    pub complete: bool,
    pub expired: bool,
    pub last_progress: i64,
    pub bytes: Vec<u8>,
    pub id: u16,
    pub session: u32,
    pub block_bytes: usize,
    pub offset: usize,
}

impl Transfer {
    fn new(id: u16, session: u32, now: i64) -> Self {
        Self {
            maps: [[0; 32]; 2],
            base: 0,
            complete: false,
            expired: false,
            last_progress: now,
            bytes: Vec::new(),
            id,
            session,
            block_bytes: 0,
            offset: 0,
        }
    }

    pub(super) fn expire(&mut self, now: i64) -> bool {
        if !self.complete && !self.expired && (now - self.last_progress).abs() >= IDLE_MS {
            self.expired = true;
            self.bytes = Vec::new();
        }
        self.expired
    }

    fn has_block(&self, n: usize) -> bool {
        self.maps[(n >> 8) & 1][(n >> 3) & 31] & (1 << (n & 7)) != 0
    }

    pub(super) fn prefix_bytes(&self) -> usize {
        self.offset + self.base * self.block_bytes
    }

    fn reset_window(&mut self, id: u16, offset: usize) {
        self.id = id;
        self.offset = offset;
        self.base = 0;
        self.maps = [[0; 32]; 2];
    }

    fn advance_base(&mut self) {
        while self.base < BLOCK_LIMIT && self.has_block(self.base) {
            if self.base & 255 == 255 {
                self.maps[(self.base >> 8) & 1] = [0; 32];
            }
            self.base += 1;
        }
    }
}

pub(super) struct Sender {
    pub transfer: Transfer,
    count: usize,
    pub next: usize,
    retry_cursor: usize,
    retry_bounds: Option<(i64, i64)>,
    sent_at: [i64; WINDOW],
}

impl Sender {
    pub(super) fn new(id: u16, session: u32, bytes: Vec<u8>, block_bytes: usize, now: i64) -> Self {
        let count = bytes.len().div_ceil(block_bytes);
        let mut transfer = Transfer::new(id, session, now);
        transfer.bytes = bytes;
        transfer.block_bytes = block_bytes;
        Self { transfer, count, next: 0, retry_cursor: 0, retry_bounds: None, sent_at: [0; WINDOW] }
    }

    // The returned range borrows the frozen object until the next sender operation.
    pub(super) fn next_block(&mut self, now: i64, retry_ms: i64) -> Option<(DataHeader, std::ops::Range<usize>)> {
        let t = &mut self.transfer;
        if t.complete || t.expire(now) {
            return None;
        }
        debug_assert!(retry_ms > 0);
        let n;
        if self.next < self.count && self.next - t.base < WINDOW {
            if t.base < self.next
                && (now - t.last_progress).abs() >= retry_ms
                && (now - self.sent_at[t.base & 255]).abs() >= retry_ms
            {
                n = t.base;
            } else {
                n = self.next;
                self.next += 1;
            }
        } else {
            if self
                .retry_bounds
                .is_some_and(|(oldest, newest)| (now - oldest).abs() < retry_ms && (now - newest).abs() < retry_ms)
            {
                return None;
            }
            let mut bounds = (i64::MAX, i64::MIN);
            let mut candidate = None;
            for _ in t.base..self.next {
                if self.retry_cursor < t.base || self.retry_cursor >= self.next {
                    self.retry_cursor = t.base;
                }
                let i = self.retry_cursor;
                self.retry_cursor += 1;
                if t.has_block(i) {
                    continue;
                }
                let sent = self.sent_at[i & 255];
                if (now - sent).abs() >= retry_ms {
                    candidate = Some(i);
                    break;
                }
                bounds.0 = bounds.0.min(sent);
                bounds.1 = bounds.1.max(sent);
            }
            let Some(candidate) = candidate else {
                self.retry_bounds = Some(bounds);
                return None;
            };
            n = candidate;
        }
        self.retry_bounds = None;
        self.sent_at[n & 255] = now;
        let start = t.offset + n * t.block_bytes;
        let end = (start + t.block_bytes).min(t.bytes.len());
        Some((DataHeader { id: t.id, block: n as u16, last: n == self.count - 1 }, start..end))
    }

    pub(super) fn resume(&mut self, id: u16, offset: usize, block_bytes: usize) {
        self.transfer.reset_window(id, offset);
        self.transfer.block_bytes = block_bytes;
        self.count = (self.transfer.bytes.len() - offset).div_ceil(block_bytes);
        self.next = 0;
        self.retry_cursor = 0;
        self.retry_bounds = None;
    }

    pub(super) fn apply_ack(&mut self, ack: &Ack, now: i64) -> bool {
        let t = &mut self.transfer;
        if ack.id != t.id || ack.session != t.session || t.complete || t.expire(now) {
            return false;
        }
        let start = usize::from(ack.group) << 8;
        let lo = t.base.saturating_sub(start);
        let hi = WINDOW.min(self.next.saturating_sub(start));
        if lo >= hi {
            return false;
        }
        let mut progress = false;
        for i in lo >> 3..=(hi - 1) >> 3 {
            let mut bits = ack.flags[i];
            if i == hi >> 3 {
                bits &= ((1u16 << (hi & 7)) - 1) as u8;
            }
            let old = &mut t.maps[usize::from(ack.group) & 1][i];
            if bits & !*old != 0 {
                *old |= bits;
                progress = true;
            }
        }
        if progress {
            t.last_progress = now;
            t.advance_base();
            t.complete = t.base == self.count;
            if t.complete {
                t.bytes = Vec::new();
            }
        }
        progress
    }
}

pub(super) struct Receiver {
    pub transfer: Transfer,
    highest: Option<usize>,
    last_size: usize,
}

impl Receiver {
    pub(super) fn new(id: u16, session: u32, now: i64) -> Self {
        Self { transfer: Transfer::new(id, session, now), highest: None, last_size: 0 }
    }

    pub(super) fn resume(&mut self, id: u16, offset: usize, now: i64) {
        self.transfer.reset_window(id, offset);
        self.transfer.block_bytes = 0;
        self.transfer.last_progress = now;
        self.highest = None;
        self.last_size = 0;
    }

    pub(super) fn ack(&self, group: u8, reply_known: bool) -> Ack {
        let t = &self.transfer;
        let flags = if usize::from(group) < t.base >> 8 { [255; 32] } else { t.maps[usize::from(group) & 1] };
        Ack { id: t.id, group, flags, session: t.session, reply_known }
    }

    // None rejects the frame; Some(false) acknowledges a duplicate without extending its lifetime.
    pub(super) fn accept(&mut self, h: DataHeader, data: &[u8], now: i64, max_bytes: usize) -> Option<bool> {
        let t = &mut self.transfer;
        if h.id != t.id || data.is_empty() || data.len() > MAX_BLOCK_BYTES || t.expire(now) {
            return None;
        }
        let n = usize::from(h.block);
        if n >= t.base + WINDOW {
            return None;
        }
        if h.last {
            if t.block_bytes > 0 && data.len() > t.block_bytes {
                return None;
            }
            if self.last_size > 0 {
                if Some(n) != self.highest || data.len() != self.last_size {
                    return None;
                }
            } else if self.highest.is_some_and(|highest| n <= highest) {
                return None;
            }
        } else {
            if n == u16::MAX as usize || (self.last_size > 0 && self.highest.is_some_and(|highest| n >= highest)) {
                return None;
            }
            if t.block_bytes == 0 {
                if self.last_size > 0 {
                    if self.last_size > data.len() {
                        return None;
                    }
                    let destination = t.offset + self.highest.unwrap() * data.len();
                    let full_size = destination + self.last_size;
                    if full_size > max_bytes {
                        return None;
                    }
                    resize(&mut t.bytes, full_size);
                    t.bytes.copy_within(t.offset..t.offset + self.last_size, destination);
                }
                t.block_bytes = data.len();
            } else if data.len() != t.block_bytes {
                return None;
            }
        }
        if n < t.base || t.has_block(n) {
            return Some(false);
        }
        let offset = t.offset + n * t.block_bytes;
        let mut needed = offset + data.len();
        if needed > t.bytes.len() {
            if needed > max_bytes {
                return None;
            }
            if !h.last {
                needed = needed.max(max_bytes.min((t.offset + BLOCK_LIMIT * t.block_bytes).min(t.bytes.len() * 2)));
            }
            resize(&mut t.bytes, needed);
        }
        t.bytes[offset..offset + data.len()].copy_from_slice(data);
        if h.last {
            self.last_size = data.len();
        }
        self.highest = Some(self.highest.map_or(n, |highest| highest.max(n)));
        t.maps[(n >> 8) & 1][(n >> 3) & 31] |= 1 << (n & 7);
        t.last_progress = now;
        if n == t.base {
            t.advance_base();
        }
        t.complete = self.last_size > 0 && t.base > self.highest.unwrap();
        Some(true)
    }

    pub(super) fn take_data(&mut self) -> Option<Vec<u8>> {
        let t = &mut self.transfer;
        if !t.complete || t.bytes.is_empty() {
            return None;
        }
        t.bytes.truncate(t.offset + self.highest.unwrap() * t.block_bytes + self.last_size);
        Some(std::mem::take(&mut t.bytes))
    }
}

fn resize(bytes: &mut Vec<u8>, size: usize) {
    if size > bytes.len() {
        bytes.reserve_exact(size - bytes.len());
    }
    bytes.resize(size, 0);
}

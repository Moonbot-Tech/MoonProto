//! Session-owned Wide transport. Limits and receipts match MoonBot's WideTransfers.
#[cfg(test)]
mod interop_tests;
#[cfg(test)]
mod tests;
mod transfer;

use super::slider::Slider;
use std::collections::{hash_map::Entry, HashMap, VecDeque};
use transfer::{Receiver, Sender};

pub(crate) const WINDOW: usize = 256;
pub(crate) const BLOCK_LIMIT: usize = 65536;
pub(crate) const MAX_BLOCK_BYTES: usize = 8000;
pub(crate) const IDLE_MS: i64 = 60_000;
pub(crate) const OBJECT_LIMIT: usize = 64 * 1024 * 1024;
pub(crate) const MSG_BIT: u64 = 1 << 63;
pub(crate) const WIRE_RESERVE: usize = 12 + 12 + 16 + 16;
const RECEIPT_MS: i64 = IDLE_MS * 2;
const REPLY_RETRY_MS: i64 = 2000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DataHeader {
    pub id: u16,
    pub block: u16,
    pub last: bool,
}

impl DataHeader {
    pub(crate) fn read(data: &[u8]) -> Option<Self> {
        if data.len() < 5 || data[4] > 1 {
            return None;
        }
        Some(Self {
            id: u16::from_le_bytes(data[..2].try_into().ok()?),
            block: u16::from_le_bytes(data[2..4].try_into().ok()?),
            last: data[4] == 1,
        })
    }
    pub(crate) fn write(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.id.to_le_bytes());
        out.extend_from_slice(&self.block.to_le_bytes());
        out.push(u8::from(self.last));
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Ack {
    pub id: u16,
    pub group: u8,
    pub flags: [u8; 32],
    pub session: u32,
    pub reply_known: bool,
}

impl Ack {
    pub(crate) fn read(data: &[u8]) -> Option<Self> {
        if data.len() != 40 {
            return None;
        }
        Some(Self {
            id: u16::from_le_bytes(data[..2].try_into().ok()?),
            group: data[2],
            flags: data[3..35].try_into().ok()?,
            session: u32::from_le_bytes(data[35..39].try_into().ok()?),
            reply_known: data[39] & 1 != 0,
        })
    }
    pub(crate) fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.id.to_le_bytes());
        out.push(self.group);
        out.extend_from_slice(&self.flags);
        out.extend_from_slice(&self.session.to_le_bytes());
        out.push(u8::from(self.reply_known));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReplyTo {
    pub id: u16,
    pub uid: u64,
}
impl ReplyTo {
    pub(crate) fn read(data: &[u8]) -> Option<Self> {
        if data.len() != 10 {
            return None;
        }
        Some(Self {
            id: u16::from_le_bytes(data[..2].try_into().ok()?),
            uid: u64::from_le_bytes(data[2..].try_into().ok()?),
        })
    }
    pub(crate) fn write(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.id.to_le_bytes());
        out.extend_from_slice(&self.uid.to_le_bytes());
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Replace {
    pub old: u16,
    pub new: u16,
    pub offset: u32,
}
impl Replace {
    pub(crate) fn read(data: &[u8]) -> Option<Self> {
        if data.len() != 8 {
            return None;
        }
        Some(Self {
            old: u16::from_le_bytes(data[..2].try_into().ok()?),
            new: u16::from_le_bytes(data[2..4].try_into().ok()?),
            offset: u32::from_le_bytes(data[4..].try_into().ok()?),
        })
    }
    pub(crate) fn write(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.old.to_le_bytes());
        out.extend_from_slice(&self.new.to_le_bytes());
        out.extend_from_slice(&self.offset.to_le_bytes());
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReplaceAck {
    pub replace: Replace,
    pub status: u8,
}
impl ReplaceAck {
    pub(crate) fn read(data: &[u8]) -> Option<Self> {
        if data.len() != 9 {
            return None;
        }
        Some(Self { replace: Replace::read(&data[..8])?, status: data[8] })
    }
    pub(crate) fn write(self, out: &mut Vec<u8>) {
        self.replace.write(out);
        out.push(self.status);
    }
}

#[derive(Default)]
pub(crate) struct SendBudget {
    last_ms: i64,
    credit: i64,
}
impl SendBudget {
    pub(crate) fn available(&mut self, now: i64, rate: i32, burst: usize) -> usize {
        self.credit = (burst as i64 * 1000).min(self.credit + 1000.min((now - self.last_ms).abs()) * i64::from(rate));
        self.last_ms = now;
        self.credit.max(0) as usize / 1000
    }
    pub(crate) fn sent(&mut self, bytes: usize) {
        self.credit -= bytes as i64 * 1000;
    }
}

pub(crate) struct Queued {
    pub cmd: u8,
    pub bytes: Vec<u8>,
    pub request_uid: u64,
}
struct Waiting {
    source: Queued,
    wire_bytes: usize,
    at: i64,
}
struct Tx {
    sender: Sender,
    request_uid: u64,
    needs_reply: bool,
    replace: Option<(Replace, usize)>,
    control_sent: Option<i64>,
    first_retry: Option<i64>,
}
struct Rx {
    receiver: Receiver,
    request_uid: u64,
    pending_acks: [u8; 32],
    data_time: Option<i64>,
}
impl Rx {
    fn new(id: u16, session: u32, now: i64) -> Self {
        Self { receiver: Receiver::new(id, session, now), request_uid: 0, pending_acks: [0; 32], data_time: None }
    }
}

pub(crate) struct Transfers {
    pub session: u32,
    pub msg_counter: u64,
    pub slider: Slider,
    limit: usize,
    byte_limit: usize,
    cursor: usize,
    next_id: u16,
    tx_bytes: usize,
    rx_bytes: usize,
    rx_count: usize,
    tx: Vec<Tx>,
    rx: HashMap<u16, Rx>,
    retired: HashMap<u16, (ReplaceAck, i64)>,
    tx_ids: HashMap<u16, Option<i64>>,
    acks: VecDeque<(u16, u8)>,
    waiting: VecDeque<Waiting>,
    waiting_bytes: usize,
    waiting_progress: i64,
    last_cleanup: i64,
}

impl Transfers {
    pub(crate) fn new(session: u32) -> Self {
        Self::with_limits(session, 64, 128 * 1024 * 1024)
    }
    fn with_limits(session: u32, limit: usize, byte_limit: usize) -> Self {
        Self {
            session,
            msg_counter: 0,
            slider: Slider::new(),
            limit,
            byte_limit,
            cursor: 0,
            next_id: 0,
            tx_bytes: 0,
            rx_bytes: 0,
            rx_count: 0,
            tx: Vec::new(),
            rx: HashMap::new(),
            retired: HashMap::new(),
            tx_ids: HashMap::new(),
            acks: VecDeque::new(),
            waiting: VecDeque::new(),
            waiting_bytes: 0,
            waiting_progress: 0,
            last_cleanup: 0,
        }
    }
    pub(crate) fn bind_session(&mut self, session: u32) {
        debug_assert!(self.tx.is_empty() && self.rx.is_empty());
        self.session = session;
    }
    pub(crate) fn has_work(&self) -> bool {
        !self.tx.is_empty() || !self.acks.is_empty() || !self.waiting.is_empty()
    }
    pub(crate) fn sending_count(&self) -> usize {
        self.tx.len() + self.waiting.len()
    }
    fn can_queue(&self, bytes: usize) -> bool {
        self.tx.len() < self.limit && bytes <= self.byte_limit - self.tx_bytes && self.tx_ids.len() < BLOCK_LIMIT
    }
    pub(crate) fn enqueue(&mut self, source: Queued, now: i64) -> Result<(), Queued> {
        let bytes = source.bytes.len() + WIRE_RESERVE;
        if source.bytes.is_empty()
            || bytes > OBJECT_LIMIT
            || bytes > self.byte_limit
            || self.sending_count() >= 2 * self.limit
            || bytes > 2 * self.byte_limit - self.tx_bytes - self.waiting_bytes
        {
            return Err(source);
        }
        if self.waiting.is_empty() {
            self.waiting_progress = now;
        }
        self.waiting.push_back(Waiting { source, wire_bytes: bytes, at: now });
        self.waiting_bytes += bytes;
        Ok(())
    }
    pub(crate) fn take_ready(&mut self) -> Option<Queued> {
        if !self.can_queue(self.waiting.front()?.wire_bytes) {
            return None;
        }
        let entry = self.waiting.pop_front().unwrap();
        self.waiting_bytes -= entry.wire_bytes;
        Some(entry.source)
    }
    fn allocate_id(&mut self, now: i64) -> Option<u16> {
        for _ in 0..BLOCK_LIMIT {
            let id = self.next_id;
            self.next_id = id.wrapping_add(1);
            let available = match self.tx_ids.get(&id) {
                None => true,
                Some(Some(at)) => (now - at).abs() >= RECEIPT_MS,
                Some(None) => false,
            };
            if available {
                self.tx_ids.insert(id, None);
                return Some(id);
            }
        }
        None
    }
    pub(crate) fn try_send(
        &mut self,
        bytes: Vec<u8>,
        block_bytes: usize,
        now: i64,
        request_uid: u64,
    ) -> Result<u16, Vec<u8>> {
        if !(1..=MAX_BLOCK_BYTES).contains(&block_bytes)
            || bytes.is_empty()
            || bytes.len() > OBJECT_LIMIT
            || bytes.len() > BLOCK_LIMIT * block_bytes
            || !self.can_queue(bytes.len())
        {
            return Err(bytes);
        }
        let Some(id) = self.allocate_id(now) else {
            return Err(bytes);
        };
        self.tx_bytes += bytes.len();
        self.tx.push(Tx {
            sender: Sender::new(id, self.session, bytes, block_bytes, now),
            request_uid,
            needs_reply: request_uid != 0,
            replace: None,
            control_sent: None,
            first_retry: None,
        });
        Ok(id)
    }
    fn remove_tx(&mut self, index: usize, now: i64) {
        let tx = self.tx.remove(index);
        self.tx_ids.insert(tx.sender.transfer.id, Some(now));
        if let Some((r, _)) = tx.replace {
            self.tx_ids.insert(r.new, Some(now));
        }
        self.tx_bytes -= tx.sender.transfer.bytes.len();
        if index < self.cursor {
            self.cursor -= 1;
        }
    }
    pub(crate) fn next_reply_to(&mut self, now: i64) -> Option<ReplyTo> {
        for tx in &mut self.tx {
            if tx.needs_reply
                && tx.replace.is_none()
                && (now - tx.sender.transfer.last_progress).abs() < IDLE_MS
                && tx.control_sent.is_none_or(|at| (now - at).abs() >= REPLY_RETRY_MS)
            {
                tx.control_sent = Some(now);
                return Some(ReplyTo { id: tx.sender.transfer.id, uid: tx.request_uid });
            }
        }
        None
    }
    fn queue_ack(rx: &mut Rx, group: u8, queue: &mut VecDeque<(u16, u8)>) {
        let byte = &mut rx.pending_acks[usize::from(group) >> 3];
        let mask = 1 << (group & 7);
        if *byte & mask == 0 {
            *byte |= mask;
            queue.push_back((rx.receiver.transfer.id, group));
        }
    }
    pub(crate) fn receive_reply_to(&mut self, reply: ReplyTo, now: i64) -> Option<(u64, i64)> {
        if reply.uid == 0 || self.retired.contains_key(&reply.id) {
            return None;
        }
        let rx = match self.rx.entry(reply.id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                if self.rx_count >= self.limit {
                    return None;
                }
                self.rx_count += 1;
                entry.insert(Rx::new(reply.id, self.session, now))
            }
        };
        let t = &rx.receiver.transfer;
        if t.expired || (!t.complete && (now - t.last_progress).abs() >= IDLE_MS) {
            return None;
        }
        let mut progress = None;
        if rx.request_uid != reply.uid {
            if rx.request_uid != 0 {
                return None;
            }
            rx.request_uid = reply.uid;
            if !t.complete {
                progress = rx.data_time.map(|at| (reply.uid, at));
            }
        }
        Self::queue_ack(rx, 0, &mut self.acks);
        progress
    }
    pub(crate) fn next_ack(&mut self) -> Option<Ack> {
        while let Some((id, group)) = self.acks.pop_front() {
            let Some(rx) = self.rx.get_mut(&id) else {
                continue;
            };
            let byte = &mut rx.pending_acks[usize::from(group) >> 3];
            let mask = 1 << (group & 7);
            if rx.receiver.transfer.expired || *byte & mask == 0 {
                continue;
            }
            *byte &= !mask;
            return Some(rx.receiver.ack(group, rx.request_uid != 0));
        }
        None
    }
    pub(crate) fn apply_ack(&mut self, ack: &Ack, now: i64) {
        if ack.session != self.session {
            return;
        }
        let Some(i) = self.tx.iter().position(|tx| tx.sender.transfer.id == ack.id && tx.replace.is_none()) else {
            return;
        };
        let tx = &mut self.tx[i];
        if ack.reply_known {
            tx.needs_reply = false;
        }
        let before = tx.sender.transfer.bytes.len();
        if tx.sender.apply_ack(ack, now) {
            tx.first_retry = None;
            if !self.waiting.is_empty() {
                self.waiting_progress = now;
            }
        }
        self.tx_bytes -= before - tx.sender.transfer.bytes.len();
        if tx.sender.transfer.complete {
            self.remove_tx(i, now);
        }
    }
    pub(crate) fn receive_data(
        &mut self,
        h: DataHeader,
        data: &[u8],
        now: i64,
    ) -> (Option<Vec<u8>>, Option<(u64, i64)>) {
        let mut fresh = false;
        let mut entry = match self.rx.entry(h.id) {
            Entry::Occupied(entry) => entry,
            Entry::Vacant(entry) => {
                if self.rx_count >= self.limit
                    || self.retired.contains_key(&h.id)
                    || usize::from(h.block) >= WINDOW
                    || data.is_empty()
                    || data.len() > MAX_BLOCK_BYTES
                {
                    return (None, None);
                }
                fresh = true;
                self.rx_count += 1;
                entry.insert_entry(Rx::new(h.id, self.session, now))
            }
        };
        let rx = entry.get_mut();
        if rx.receiver.transfer.expired {
            return (None, None);
        }
        let before = rx.receiver.transfer.bytes.len();
        let available = OBJECT_LIMIT.min(self.byte_limit - self.rx_bytes + before);
        let progress = rx.receiver.accept(h, data, now, available);
        if progress.is_none() {
            self.rx_bytes = self.rx_bytes - before + rx.receiver.transfer.bytes.len();
            if fresh {
                entry.remove();
                self.rx_count -= 1;
            } else if rx.receiver.transfer.expired {
                self.rx_count -= 1;
            }
            return (None, None);
        }
        let report =
            progress == Some(true) && (rx.request_uid == 0 || rx.data_time.is_none_or(|at| (now - at).abs() >= 1000));
        if report {
            rx.data_time = Some(now);
        }
        let uid = rx.request_uid;
        let delivered = rx.receiver.take_data();
        if delivered.is_some() {
            self.rx_count -= 1;
        }
        self.rx_bytes = self.rx_bytes - before + rx.receiver.transfer.bytes.len();
        Self::queue_ack(rx, (h.block >> 8) as u8, &mut self.acks);
        (delivered, (report && uid != 0).then_some((uid, now)))
    }
    fn start_replace(&mut self, i: usize, block_bytes: usize, now: i64) -> bool {
        let Some(new) = self.allocate_id(now) else {
            return false;
        };
        let tx = &mut self.tx[i];
        tx.replace = Some((
            Replace { old: tx.sender.transfer.id, new, offset: tx.sender.transfer.prefix_bytes() as u32 },
            block_bytes,
        ));
        tx.control_sent = None;
        true
    }
    pub(crate) fn next_data(
        &mut self,
        now: i64,
        retry_ms: i64,
        max_bytes: usize,
        fallback: usize,
        out: &mut Vec<u8>,
    ) -> bool {
        if max_bytes == 0 {
            return false;
        }
        for _ in 0..self.tx.len() {
            if self.cursor >= self.tx.len() {
                self.cursor = 0;
            }
            let i = self.cursor;
            self.cursor += 1;
            let tx = &mut self.tx[i];
            let t = &tx.sender.transfer;
            if tx.replace.is_some() || (now - t.last_progress).abs() >= IDLE_MS {
                continue;
            }
            let remaining = t.bytes.len() - t.prefix_bytes();
            if t.block_bytes > max_bytes && remaining > max_bytes {
                if remaining > BLOCK_LIMIT * max_bytes {
                    continue;
                }
                if tx.sender.next == 0 {
                    tx.sender.resume(t.id, t.prefix_bytes(), max_bytes);
                } else {
                    self.start_replace(i, max_bytes, now);
                    continue;
                }
            }
            let tx = &mut self.tx[i];
            let next = tx.sender.next;
            let Some((h, range)) = tx.sender.next_block(now, retry_ms) else {
                continue;
            };
            if fallback > 0 && range.len() > fallback && usize::from(h.block) < next {
                if let Some(first) = tx.first_retry {
                    if (now - first).abs() >= 2000.max(4 * retry_ms)
                        && tx.sender.transfer.bytes.len() - tx.sender.transfer.prefix_bytes() <= BLOCK_LIMIT * fallback
                        && self.start_replace(i, fallback, now)
                    {
                        continue;
                    }
                } else {
                    tx.first_retry = Some(now);
                }
            }
            h.write(out);
            out.extend_from_slice(&self.tx[i].sender.transfer.bytes[range]);
            return true;
        }
        false
    }
    pub(crate) fn next_replace(&mut self, now: i64, retry_ms: i64) -> Option<Replace> {
        for tx in &mut self.tx {
            if let Some((r, _)) = tx.replace {
                if (now - tx.sender.transfer.last_progress).abs() < IDLE_MS
                    && tx.control_sent.is_none_or(|at| (now - at).abs() >= retry_ms)
                {
                    tx.control_sent = Some(now);
                    return Some(r);
                }
            }
        }
        None
    }
    pub(crate) fn receive_replace(&mut self, r: Replace, now: i64) -> Option<ReplaceAck> {
        if r.new == r.old || r.offset > i32::MAX as u32 {
            return None;
        }
        if let Some((receipt, _)) = self.retired.get(&r.old) {
            return (receipt.replace == r).then_some(*receipt);
        }
        if self.rx.contains_key(&r.new) || self.retired.contains_key(&r.new) {
            return None;
        }
        if self.rx.get(&r.old).is_none_or(|rx| rx.receiver.transfer.expired) && self.rx_count >= self.limit {
            return None;
        }
        let mut reply = ReplaceAck { replace: r, status: 0 };
        let mut rx = if let Some(rx) = self.rx.remove(&r.old) {
            rx
        } else {
            self.rx_count += 1;
            reply.status = 1;
            Rx::new(r.new, self.session, now)
        };
        let t = &rx.receiver.transfer;
        if t.complete {
            reply.status = 2;
        } else {
            if t.expired || (now - t.last_progress).abs() >= IDLE_MS {
                if t.expired {
                    self.rx_count += 1;
                }
                self.rx_bytes -= t.bytes.len();
                rx = Rx::new(r.new, self.session, now);
                reply.status = 1;
            } else if r.offset as usize > t.prefix_bytes() {
                reply.status = 1;
            }
            let offset = if reply.status == 1 { 0 } else { r.offset as usize };
            if offset == 0 {
                rx.data_time = None;
            }
            rx.pending_acks = [0; 32];
            rx.receiver.resume(r.new, offset, now);
            self.rx.insert(r.new, rx);
        }
        self.retired.insert(r.old, (reply, now));
        Some(reply)
    }
    pub(crate) fn apply_replace_ack(&mut self, ack: ReplaceAck, now: i64) {
        let Some(i) = self.tx.iter().position(|tx| tx.replace.is_some_and(|(r, _)| r == ack.replace)) else {
            return;
        };
        if ack.status == 2 {
            self.remove_tx(i, now);
        } else if ack.status <= 1 {
            let tx = &mut self.tx[i];
            let offset = if ack.status == 1 { 0 } else { ack.replace.offset as usize };
            let (_, block_bytes) = tx.replace.unwrap();
            if tx.sender.transfer.bytes.len() - offset > BLOCK_LIMIT * block_bytes {
                self.remove_tx(i, now);
                return;
            }
            self.tx_ids.insert(tx.sender.transfer.id, Some(now));
            tx.sender.resume(ack.replace.new, offset, block_bytes);
            tx.first_retry = None;
            tx.replace = None;
            tx.needs_reply = tx.request_uid != 0;
            tx.control_sent = None;
        }
    }
    pub(crate) fn cleanup(&mut self, now: i64) {
        if (now - self.last_cleanup).abs() < 1000 { return; }
        self.last_cleanup = now;
        if !self.waiting.is_empty() && (now - self.waiting_progress).abs() >= IDLE_MS {
            while self.waiting.front().is_some_and(|entry| (now - entry.at).abs() >= IDLE_MS) {
                self.waiting_bytes -= self.waiting.pop_front().unwrap().wire_bytes;
            }
        }
        for i in (0..self.tx.len()).rev() {
            if (now - self.tx[i].sender.transfer.last_progress).abs() >= IDLE_MS {
                self.remove_tx(i, now);
            }
        }
        self.rx.retain(|_, rx| {
            let t = &mut rx.receiver.transfer;
            let age = (now - t.last_progress).abs();
            if age >= IDLE_MS && !t.complete && !t.expired {
                self.rx_bytes -= t.bytes.len();
                t.expire(now);
                self.rx_count -= 1;
            }
            age < RECEIPT_MS
        });
        self.retired.retain(|_, (_, at)| (now - *at).abs() < RECEIPT_MS);
        self.tx_ids.retain(|_, at| at.is_none_or(|at| (now - at).abs() < RECEIPT_MS));
    }
}

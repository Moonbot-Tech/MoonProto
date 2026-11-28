use super::payload::Payload;
/// Slicing engine — receive side.
/// Byte-exact port of TMoonProtoSlicedData / OnNewSliced from MoonProtoIntStruct.pas.
///
/// Wire format of MPC_Sliced payload (after header strip):
///   SliceHeader (4 bytes): DatagramNum:u16 + BlockNum:u8 + MaxBlockNum:u8
///   Block data: variable length
///
/// Block 0 additionally contains: cmd:u8 before the data.
/// Reassembly: sort by BlockNum, strip SliceHeader from each, extract cmd from block 0.
use std::collections::{hash_map::Entry, HashMap};
#[cfg(feature = "diagnostic-trace")]
use std::sync::OnceLock;
use zerocopy::byteorder::little_endian::{U16 as LeU16, U32 as LeU32};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

#[cfg(feature = "diagnostic-trace")]
pub(crate) fn trace_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("MOONPROTO_TRACE_SLICES")
            .map(|v| {
                let v = v.to_string_lossy();
                !(v.is_empty() || v == "0" || v.eq_ignore_ascii_case("false"))
            })
            .unwrap_or(false)
    })
}

#[cfg(not(feature = "diagnostic-trace"))]
#[inline(always)]
pub(crate) fn trace_enabled() -> bool {
    false
}

pub(crate) fn acked_count(flags: &[u8; 32], blocks_count: usize) -> usize {
    (0..blocks_count)
        .filter(|block| flags[block / 8] & (1 << (block % 8)) != 0)
        .count()
}

pub(crate) fn missing_preview(flags: &[u8; 32], blocks_count: usize) -> String {
    let mut out = String::new();
    let mut shown = 0usize;
    for block in 0..blocks_count {
        if flags[block / 8] & (1 << (block % 8)) == 0 {
            if shown > 0 {
                out.push(',');
            }
            if shown >= 24 {
                out.push_str("...");
                break;
            }
            out.push_str(&block.to_string());
            shown += 1;
        }
    }
    if out.is_empty() {
        "none".to_string()
    } else {
        out
    }
}

/// TMoonProtoSliceHeader — 4 bytes packed
#[derive(Debug, Clone, Copy)]
pub(crate) struct SliceHeader {
    pub datagram_num: u16,
    pub block_num: u8,
    pub max_block_num: u8,
}

#[repr(C, packed)]
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
struct WireSliceHeader {
    datagram_num: LeU16,
    block_num: u8,
    max_block_num: u8,
}

pub(crate) const SLICE_HEADER_SIZE: usize = std::mem::size_of::<WireSliceHeader>();
const _: [(); 4] = [(); SLICE_HEADER_SIZE];

impl SliceHeader {
    fn from_wire(wire: WireSliceHeader) -> Self {
        Self {
            datagram_num: wire.datagram_num.get(),
            block_num: wire.block_num,
            max_block_num: wire.max_block_num,
        }
    }

    fn to_wire(self) -> WireSliceHeader {
        WireSliceHeader {
            datagram_num: LeU16::new(self.datagram_num),
            block_num: self.block_num,
            max_block_num: self.max_block_num,
        }
    }

    pub(crate) fn from_bytes(data: &[u8]) -> Option<Self> {
        if data.len() < SLICE_HEADER_SIZE {
            return None;
        }
        Some(Self::from_wire(
            WireSliceHeader::read_from_bytes(&data[..SLICE_HEADER_SIZE]).ok()?,
        ))
    }

    pub(crate) fn write_to(self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.to_wire().as_bytes());
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct BlockSpan {
    offset: u32,
    len: u32,
    present: bool,
}

/// Tracks all blocks of one datagram being received
#[derive(Debug)]
pub(crate) struct SlicedData {
    // Parsed from the wire and set at construction, but not read downstream;
    // kept to mirror TMoonProtoSlicedData's DatagramNum field. Do not delete.
    #[allow(dead_code)]
    pub datagram_num: u16,
    pub(crate) blocks_count: usize, // MaxBlockNum + 1
    // Delphi drops malformed slices whose BlockNum is outside MaxBlockNum+1.
    // ACK flags stay in the same 256-bit shape, but invalid blocks do not
    // mutate the datagram payload or completion count.
    block_spans: [BlockSpan; 256],
    block_payloads: Vec<u8>,
    received_count: usize,
    completion_returned: bool,
    last_progress_ms: i64,
    pub(crate) ack_flags: [u8; 32], // TMoonProtoFlag256 = set of byte = 32 bytes
    pub(crate) dup_count: u8,       // DupCount (matches IntStruct.pas:539)
}

impl SlicedData {
    pub(crate) fn new(datagram_num: u16, max_block_num: u8) -> Self {
        let count = (max_block_num as usize) + 1;
        Self {
            datagram_num,
            blocks_count: count,
            block_spans: [BlockSpan::default(); 256],
            block_payloads: Vec::new(),
            received_count: 0,
            completion_returned: false,
            last_progress_ms: 0,
            ack_flags: [0u8; 32],
            dup_count: 0,
        }
    }

    /// Receive a piece. Returns true if this completes the datagram.
    pub(crate) fn receive_piece(&mut self, block_num: u8, payload: &[u8]) -> bool {
        let idx = block_num as usize;

        if idx >= self.blocks_count {
            return false;
        }

        // Set ACK flag (set of byte semantics: byte index = block_num / 8, bit = block_num % 8)
        self.ack_flags[idx / 8] |= 1 << (idx % 8);

        let span = &mut self.block_spans[idx];
        if span.present {
            self.dup_count = self.dup_count.saturating_add(1);
        } else {
            let offset = self.block_payloads.len();
            self.block_payloads.extend_from_slice(payload);
            *span = BlockSpan {
                offset: offset as u32,
                len: payload.len() as u32,
                present: true,
            };
            self.received_count += 1;
        }

        self.received_count == self.blocks_count
    }

    pub(crate) fn is_complete(&self) -> bool {
        self.received_count == self.blocks_count
    }

    /// Reassemble the complete message. Returns (cmd, data).
    /// Block 0: SliceHeader already stripped by caller, first byte = cmd, rest = data.
    /// Block N>0: SliceHeader already stripped, all = data.
    pub(crate) fn assemble(&mut self) -> Option<(u8, Payload)> {
        if !self.is_complete() {
            return None;
        }
        let first = self.block_spans[0];
        let cmd = if first.len == 0 {
            0
        } else {
            self.block_payloads[first.offset as usize]
        };
        let skip = usize::from(first.len != 0);
        let mut offset = 0;
        let ordered = self.block_spans[..self.blocks_count].iter().all(|span| {
            let matches = span.offset as usize == offset;
            offset += span.len as usize;
            matches
        });
        if ordered {
            let mut result = Payload::from(std::mem::take(&mut self.block_payloads));
            result.restrict(skip..result.len());
            return Some((cmd, result));
        }
        // Reordered fragments need one ordered materialization; duplicates
        // retain the first accepted span. Fragment lengths need not be equal.
        let mut result = Vec::with_capacity(self.block_payloads.len().saturating_sub(skip));
        for (index, span) in self.block_spans[..self.blocks_count].iter().enumerate() {
            let start = span.offset as usize + if index == 0 { skip } else { 0 };
            let end = span.offset as usize + span.len as usize;
            result.extend_from_slice(&self.block_payloads[start..end]);
        }
        Some((cmd, result.into()))
    }
}

#[repr(C, packed)]
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
struct WireSlicedAck {
    flags: [u8; 32],
    datagram_num: LeU16,
    session: LeU32,
}

/// ACK256 wire format: 32 bytes flags + 2 bytes DatagramNum + 4 bytes Session = 38 bytes.
pub(crate) const ACK256_WIRE_SIZE: usize = std::mem::size_of::<WireSlicedAck>();
const _: [(); 38] = [(); ACK256_WIRE_SIZE];
pub(crate) type SlicedPayloadResult = Option<(u16, u8, Payload, u8, usize)>;
pub(crate) type SlicedProcessResult = (SlicedPayloadResult, [u8; ACK256_WIRE_SIZE]);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SlicedReceiveProgress {
    pub(crate) unique_blocks: u64,
    pub(crate) unique_payload_bytes: u64,
    pub(crate) duplicate_blocks: u64,
    pub(crate) active_transfers: usize,
    pub(crate) active_received_blocks: usize,
    pub(crate) active_expected_blocks: usize,
    pub(crate) last_progress_ms: Option<i64>,
}

pub(crate) fn build_ack_bytes(
    flags: &[u8; 32],
    datagram_num: u16,
    session: u32,
) -> [u8; ACK256_WIRE_SIZE] {
    let mut buf = [0u8; ACK256_WIRE_SIZE];
    let wire = WireSlicedAck {
        flags: *flags,
        datagram_num: LeU16::new(datagram_num),
        session: LeU32::new(session),
    };
    buf.copy_from_slice(wire.as_bytes());
    buf
}

pub(crate) fn parse_ack_bytes(payload: &[u8]) -> Option<([u8; 32], u16, u32)> {
    if payload.len() < ACK256_WIRE_SIZE {
        return None;
    }
    let wire = WireSlicedAck::read_from_bytes(&payload[..ACK256_WIRE_SIZE]).ok()?;
    Some((wire.flags, wire.datagram_num.get(), wire.session.get()))
}

/// Receiving state: tracks all in-progress datagrams.
/// Matches TMoonProtoClient.Receiving: TDictionary<TDatagramNum, TMoonProtoSlicedData>
pub(crate) struct SlicingReceiver {
    pub(crate) receiving: HashMap<u16, SlicedData>,
    // Monotonic useful-progress counter for this Client lifetime. Session
    // resets preserve it; init deadlines only compare successive values.
    progress_epoch: u64,
    unique_payload_bytes: u64,
    duplicate_blocks: u64,
    last_progress_ms: Option<i64>,
    completed: Box<CompletedDatagrams>,
    last_online: i64,
    last_cleaned_received: i64,
}

// Completed messages use the core's bounded ring. Another full number in the
// same slot replaces its previous mark; active assemblies do not use this ring.
const LAST_RECVD_BUF_SIZE: usize = 4096;
const TIME_WHEN_CAN_RECEIVE_RPT: i64 = 9000; // ms
const SLICED_PROGRESS_TIMEOUT_MS: i64 = 60_000;
// Client time is monotonic milliseconds since creation; completion at zero is valid.
const NEVER_RECEIVED_MS: i64 = -TIME_WHEN_CAN_RECEIVE_RPT - 1;

// Parallel arrays add only two bytes per slot and share one allocation.
struct CompletedDatagrams {
    times: [i64; LAST_RECVD_BUF_SIZE],
    numbers: [u16; LAST_RECVD_BUF_SIZE],
}

impl Default for SlicingReceiver {
    fn default() -> Self {
        Self::new()
    }
}

impl SlicingReceiver {
    pub(crate) fn new() -> Self {
        Self {
            receiving: HashMap::new(),
            progress_epoch: 0,
            unique_payload_bytes: 0,
            duplicate_blocks: 0,
            last_progress_ms: None,
            completed: Box::new(CompletedDatagrams {
                times: [NEVER_RECEIVED_MS; LAST_RECVD_BUF_SIZE], numbers: [0; LAST_RECVD_BUF_SIZE],
            }),
            last_online: 0,
            last_cleaned_received: 0,
        }
    }

    pub(crate) fn set_last_online(&mut self, ms: i64) {
        self.last_online = ms;
    }

    #[inline]
    #[cfg(test)]
    pub(crate) fn progress_epoch(&self) -> u64 {
        self.progress_epoch
    }

    pub(crate) fn progress_snapshot(&self) -> SlicedReceiveProgress {
        let mut active_received_blocks = 0usize;
        let mut active_expected_blocks = 0usize;
        for sliced in self.receiving.values() {
            active_received_blocks = active_received_blocks.saturating_add(sliced.received_count);
            active_expected_blocks = active_expected_blocks.saturating_add(sliced.blocks_count);
        }
        SlicedReceiveProgress {
            unique_blocks: self.progress_epoch,
            unique_payload_bytes: self.unique_payload_bytes,
            duplicate_blocks: self.duplicate_blocks,
            active_transfers: self.receiving.len(),
            active_received_blocks,
            active_expected_blocks,
            last_progress_ms: self.last_progress_ms,
        }
    }

    pub(crate) fn reset_session(&mut self) {
        let progress_epoch = self.progress_epoch;
        let unique_payload_bytes = self.unique_payload_bytes;
        let duplicate_blocks = self.duplicate_blocks;
        let last_progress_ms = self.last_progress_ms;
        *self = Self::new();
        self.progress_epoch = progress_epoch;
        self.unique_payload_bytes = unique_payload_bytes;
        self.duplicate_blocks = duplicate_blocks;
        self.last_progress_ms = last_progress_ms;
    }

    /// Matches `TMoonProtoClient.DoCleanUp`: reader-side cleanup is driven by
    /// accepted incoming packets and runs before command-specific handling.
    pub(crate) fn do_cleanup(&mut self) {
        if (self.last_cleaned_received - self.last_online).abs() > 5000 {
            self.clear_old();
            self.last_cleaned_received = self.last_online;
        }
    }

    /// Process an incoming MPC_Sliced packet payload (after outer header strip).
    /// Returns: (Option<(datagram_num, cmd, data, dup_count, blocks_count)>, ack_bytes).
    ///
    /// This matches `TMoonProtoClient.OnNewSliced`: it updates the receiving
    /// dictionary and returns the completed `TMoonProtoSlicedData` equivalent.
    /// The caller must run `DataReadInt` first and only then remove the datagram
    /// from `Receiving`, like `TMoonProtoBaseNet.OnNewSliced`.
    #[cfg(test)]
    pub(crate) fn on_new_sliced(&mut self, payload: &[u8]) -> SlicedProcessResult {
        self.on_new_sliced_with_session(payload, 0)
    }

    pub(crate) fn on_new_sliced_with_session(
        &mut self,
        payload: &[u8],
        ack_session: u32,
    ) -> SlicedProcessResult {
        let trace = trace_enabled();
        let hdr = match SliceHeader::from_bytes(payload) {
            Some(h) => h,
            None => {
                if trace {
                    eprintln!(
                        "[slice-rx] t={} malformed len={} action=drop-no-header",
                        self.last_online,
                        payload.len()
                    );
                }
                return (None, [0u8; ACK256_WIRE_SIZE]);
            }
        };

        let block_data = &payload[SLICE_HEADER_SIZE..];
        let datagram_num = hdr.datagram_num;
        let mut action = "existing";

        // Incomplete assemblies are independent of the completed-message ring.
        let sliced = match self.receiving.entry(datagram_num) {
            Entry::Occupied(mut entry) => {
                if entry.get().blocks_count != hdr.max_block_num as usize + 1 {
                    action = "recreate-maxblock-change";
                    entry.insert(SlicedData::new(datagram_num, hdr.max_block_num));
                }
                entry.into_mut()
            }
            Entry::Vacant(entry) => {
                let idx = datagram_num as usize % LAST_RECVD_BUF_SIZE;
                let completed_at = self.completed.times[idx];
                if completed_at != NEVER_RECEIVED_MS && self.completed.numbers[idx] == datagram_num
                    && (self.last_online - completed_at).abs() <= TIME_WHEN_CAN_RECEIVE_RPT
                {
                    self.duplicate_blocks = self.duplicate_blocks.saturating_add(1);
                    if trace {
                        eprintln!("[slice-rx] t={} d={} b={}/{} len={} action=already-complete-full-ack",
                            self.last_online, datagram_num, hdr.block_num, hdr.max_block_num, block_data.len());
                    }
                    return (None, build_ack_bytes(&[0xFF; 32], datagram_num, ack_session));
                }
                action = "new";
                entry.insert(SlicedData::new(datagram_num, hdr.max_block_num))
            }
        };

        // Add the piece
        if sliced.completion_returned {
            // The runtime removes the entry after synchronous dispatch. Until
            // then, never assemble its already-transferred payload again.
            self.duplicate_blocks = self.duplicate_blocks.saturating_add(1);
            let full_ack = build_ack_bytes(&[0xFFu8; 32], datagram_num, ack_session);
            if trace {
                eprintln!(
                    "[slice-rx-complete] t={} d={} block_after_complete=true full_ack=true blocks={}",
                    self.last_online, datagram_num, sliced.blocks_count
                );
            }
            return (None, full_ack);
        }
        let received_before = sliced.received_count;
        let duplicates_before = sliced.dup_count;
        let complete = sliced.receive_piece(hdr.block_num, block_data);
        if sliced.received_count != received_before {
            sliced.last_progress_ms = self.last_online;
            self.progress_epoch = self.progress_epoch.wrapping_add(1);
            self.unique_payload_bytes = self
                .unique_payload_bytes
                .saturating_add(block_data.len() as u64);
            self.last_progress_ms = Some(self.last_online);
        }
        if sliced.dup_count != duplicates_before {
            self.duplicate_blocks = self.duplicate_blocks.saturating_add(1);
        }
        let ack = build_ack_bytes(&sliced.ack_flags, datagram_num, ack_session);
        if trace {
            let got = sliced.received_count;
            let total = sliced.blocks_count;
            let acked = acked_count(&sliced.ack_flags, total);
            eprintln!(
                "[slice-rx] t={} d={} b={}/{} action={} got={}/{} acked={} dup={} complete={} missing={}",
                self.last_online,
                datagram_num,
                hdr.block_num,
                hdr.max_block_num,
                action,
                got,
                total,
                acked,
                sliced.dup_count,
                complete,
                missing_preview(&sliced.ack_flags, total)
            );
        }

        if complete {
            let dup_count = sliced.dup_count;
            let blocks_count = sliced.blocks_count;
            let assembled = sliced
                .assemble()
                .map(|(cmd, data)| (datagram_num, cmd, data, dup_count, blocks_count));
            if assembled.is_some() {
                sliced.completion_returned = true;
                let idx = datagram_num as usize % LAST_RECVD_BUF_SIZE;
                self.completed.times[idx] = self.last_online;
                self.completed.numbers[idx] = datagram_num;
            }
            if trace {
                match &assembled {
                    Some((_, cmd, data, dup_count, blocks_count)) => eprintln!(
                        "[slice-rx-complete] t={} d={} inner_cmd={} len={} dup={} blocks={}",
                        self.last_online,
                        datagram_num,
                        cmd,
                        data.len(),
                        dup_count,
                        blocks_count
                    ),
                    None => eprintln!(
                        "[slice-rx-complete] t={} d={} assemble_failed=true blocks={}",
                        self.last_online, datagram_num, blocks_count
                    ),
                }
            }
            (assembled, ack)
        } else {
            (None, ack)
        }
    }

    /// Release assemblies after a minute without a new valid block.
    /// Expiration never marks an incomplete datagram as delivered.
    pub(crate) fn clear_old(&mut self) {
        let last_online = self.last_online;
        self.receiving.retain(|_, sliced|
            (last_online - sliced.last_progress_ms).abs() <= SLICED_PROGRESS_TIMEOUT_MS);
    }
}

#[cfg(test)]
mod tests;

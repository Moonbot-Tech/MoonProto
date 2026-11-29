use super::*;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

struct Peer {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}
impl Peer {
    fn new() -> Self {
        let path = std::env::var_os("MOONPROTO_DELPHI_WIDE_PEER")
            .expect("set MOONPROTO_DELPHI_WIDE_PEER to the compiled tests/wide_peer.dpr");
        let mut child =
            Command::new(path).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit()).spawn().unwrap();
        let input = child.stdin.take().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        assert_eq!(line.trim(), "READY");
        Self { child, input, output }
    }
    fn call(&mut self, text: &str) -> String {
        writeln!(self.input, "{text}").unwrap();
        self.input.flush().unwrap();
        let mut line = String::new();
        assert!(self.output.read_line(&mut line).unwrap() > 0, "Delphi peer stopped after {text}");
        line.trim().to_owned()
    }
    fn state(&mut self, now: i64) -> Vec<u64> {
        let line = self.call(&format!("STATE {now}"));
        assert!(line.starts_with("STATE "), "{line}");
        line.split_whitespace().skip(1).map(|n| n.parse().unwrap()).collect()
    }
}
impl Drop for Peer {
    fn drop(&mut self) {
        let _ = writeln!(self.input, "QUIT");
        let _ = self.input.flush();
        let _ = self.child.wait();
    }
}

fn pattern(size: usize) -> Vec<u8> {
    (0..size).map(|i| ((i * 131 + (i >> 7) * 29 + (i >> 15) + 17) & 255) as u8).collect()
}
fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(DIGITS[usize::from(b >> 4)] as char);
        out.push(DIGITS[usize::from(b & 15)] as char);
    }
    out
}
fn unhex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .chunks_exact(2)
        .map(|chunk| {
            let s = std::str::from_utf8(chunk).unwrap();
            u8::from_str_radix(s, 16).unwrap()
        })
        .collect()
}
fn next(w: &mut Transfers, now: i64, max: usize, fallback: usize) -> Option<(u8, Vec<u8>)> {
    let mut bytes = Vec::new();
    let cmd = if let Some(ack) = w.next_ack() {
        ack.write(&mut bytes);
        39
    } else if let Some(r) = w.next_reply_to(now) {
        r.write(&mut bytes);
        42
    } else if let Some(r) = w.next_replace(now, 100) {
        r.write(&mut bytes);
        40
    } else if w.next_data(now, 100, max, fallback, &mut bytes) {
        38
    } else {
        return None;
    };
    Some((cmd, bytes))
}

#[test]
#[ignore = "requires a compiled Delphi Wide peer from tests/wide_peer.dpr"]
fn rust_delphi_slow_loss_mtu_repeats_and_memory_release() {
    let mut peer = Peer::new();
    let size = 3_710_013;
    let expected = pattern(size);
    let mut rust = Transfers::new(0x87654321);
    let mut now = 0;
    let mut deliveries = 0;
    let mut random = 19u32;
    let mut heap = Vec::new();
    for round in 0..3 {
        let begin = now;
        rust.try_send(expected.clone(), 8000, now, 100 + round).unwrap();
        assert!(peer.call(&format!("SEND {size} 8000 {} {now}", 200 + round)).starts_with("QUEUED "));
        let mut last_progress = begin;
        let mut bound = false;
        let mut changed = false;
        let mut peak = (0, 0);
        loop {
            now += 10;
            assert!(now - begin < 180_000, "cross-language completion timeout round={round}");
            let max = if now - begin < 2000 || round == 1 { 8000 } else { 1180 };
            let server = peer.call(&format!("NEXT {now} {max} 1180"));
            let fields: Vec<_> = server.split_whitespace().collect();
            assert_eq!(fields[0], "FRAME");
            let cmd: u8 = fields[1].parse().unwrap();
            if cmd != 0 {
                let bytes = unhex(fields[2]);
                random = random.wrapping_mul(1664525).wrapping_add(1013904223);
                let lost = random % 7 == 0
                    || (cmd == 42 && now - begin < 6000)
                    || (cmd == 38 && now - begin >= 2000 && bytes.len() > 1185);
                if !lost {
                    match cmd {
                        38 => {
                            let h = DataHeader::read(&bytes).unwrap();
                            let (data, progress) = rust.receive_data(h, &bytes[5..], now);
                            if let Some(data) = data {
                                assert_eq!(data, expected);
                                deliveries += 1;
                            }
                            if let Some((uid, at)) = progress {
                                assert_eq!(uid, 200 + round);
                                last_progress = at;
                                bound = true;
                            }
                            assert_eq!(rust.receive_data(h, &bytes[5..], now), (None, None));
                        }
                        39 => rust.apply_ack(&Ack::read(&bytes).unwrap(), now),
                        40 => {
                            changed = true;
                            if let Some(ack) = rust.receive_replace(Replace::read(&bytes).unwrap(), now) {
                                let mut frame = Vec::new();
                                ack.write(&mut frame);
                                peer.call(&format!("PUSH 41 {now} {}", hex(&frame)));
                            }
                        }
                        41 => rust.apply_replace_ack(ReplaceAck::read(&bytes).unwrap(), now),
                        42 => {
                            if let Some((uid, at)) = rust.receive_reply_to(ReplyTo::read(&bytes).unwrap(), now) {
                                assert_eq!(uid, 200 + round);
                                assert!(at <= now);
                                last_progress = at;
                                bound = true;
                            }
                        }
                        _ => panic!("unexpected Delphi frame {cmd}"),
                    }
                }
            }
            if let Some((cmd, bytes)) = next(&mut rust, now, max, 1180) {
                random = random.wrapping_mul(1664525).wrapping_add(1013904223);
                let lost = random % 5 == 0
                    || (cmd == 42 && now - begin < 4000)
                    || (cmd == 38 && now - begin >= 2000 && bytes.len() > 1185);
                if !lost {
                    let result = peer.call(&format!("PUSH {cmd} {now} {}", hex(&bytes)));
                    let fields: Vec<_> = result.split_whitespace().collect();
                    if fields[0] == "REPLY" {
                        assert_eq!(fields[1], "41");
                        if random % 11 != 0 {
                            rust.apply_replace_ack(ReplaceAck::read(&unhex(fields[2])).unwrap(), now);
                        }
                    } else {
                        assert_eq!(fields[0], "ACCEPT");
                    }
                }
            }
            // Slow, small blocks are allowed to take much longer than 15 seconds.
            if bound && deliveries <= round {
                assert!(now - last_progress < 15_000);
            }
            if (now - begin) % 1000 == 0 {
                rust.cleanup(now);
                let state = peer.state(now);
                peak.0 = peak.0.max(state[2]);
                peak.1 = peak.1.max(state[3]);
                if rust.sending_count() == 0 && state[0] == 0 {
                    assert_eq!(deliveries, round + 1);
                    assert_eq!(state[4], round + 1);
                    assert_eq!(state[5], size as u64 * (round + 1));
                    assert_eq!((rust.tx_bytes, rust.rx_bytes, state[2], state[3]), (0, 0, 0, 0));
                    assert!(now - begin > 15_000 && changed);
                    now += RECEIPT_MS + 1;
                    rust.cleanup(now);
                    let state = peer.state(now);
                    heap.push(state[6]);
                    println!(
                        "interop round={round} virtual_ms={} delphi_peak_tx={} delphi_peak_rx={} heap_after={}",
                        now - begin - RECEIPT_MS - 1,
                        peak.0,
                        peak.1,
                        state[6]
                    );
                    break;
                }
            }
        }
    }
    // Warmed allocator/metadata may keep capacity; repeated rounds must not retain archive-sized buffers.
    assert!(heap[2] <= heap[0] + 128 * 1024, "Delphi live allocations grew across completed rounds: {heap:?}");
    for round in 0..3 {
        rust.try_send(expected.clone(), 1180, now, 500 + round).unwrap();
        peer.call(&format!("SEND {size} 1180 {} {now}", 600 + round));
        let begin = now;
        while now - begin < IDLE_MS + 1000 {
            now += 100;
            let line = peer.call(&format!("NEXT {now} 1180 0"));
            let fields: Vec<_> = line.split_whitespace().collect();
            if fields[1] == "38" {
                let frame = unhex(fields[2]);
                let h = DataHeader::read(&frame).unwrap();
                assert!(rust.receive_data(h, &frame[5..], now).0.is_none());
            }
            if let Some((38, frame)) = next(&mut rust, now, 1180, 0) {
                peer.call(&format!("PUSH 38 {now} {}", hex(&frame)));
            }
            rust.cleanup(now);
            peer.state(now);
        }
        now += IDLE_MS + RECEIPT_MS;
        rust.cleanup(now);
        let state = peer.state(now);
        assert_eq!((rust.sending_count(), rust.tx_bytes, rust.rx_count, rust.rx_bytes), (0, 0, 0, 0));
        assert_eq!(&state[..4], &[0, 0, 0, 0]);
        assert!(state[6] <= heap[0] + 128 * 1024);
    }
}

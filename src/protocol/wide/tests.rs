use super::*;

fn data(size: usize) -> Vec<u8> {
    (0..size).map(|n| ((n * 17) ^ (n >> 8) ^ (n >> 16)) as u8).collect()
}

#[test]
fn headers_match_delphi_packed_layout() {
    let mut out = Vec::new();
    DataHeader { id: 0x1234, block: 0x5678, last: true }.write(&mut out);
    assert_eq!(out, [0x34, 0x12, 0x78, 0x56, 1]);
    assert!(DataHeader::read(&[0, 0, 0, 0, 2]).is_none());
    let ack = Ack { id: 0x1234, group: 7, flags: [0xa5; 32], session: 0x87654321, reply_known: true };
    out.clear();
    ack.write(&mut out);
    assert_eq!(out.len(), 40);
    assert_eq!(&out[35..], &[0x21, 0x43, 0x65, 0x87, 1]);
    assert_eq!(Ack::read(&out), Some(ack));
    let reply = ReplyTo { id: 17, uid: 0x1234567890abcdef };
    out.clear();
    reply.write(&mut out);
    assert_eq!(out.len(), 10);
    assert_eq!(ReplyTo::read(&out), Some(reply));
    let replace = ReplaceAck { replace: Replace { old: 0x1234, new: 0x2345, offset: 0x12345678 }, status: 1 };
    out.clear();
    replace.write(&mut out);
    assert_eq!(out, [0x34, 0x12, 0x45, 0x23, 0x78, 0x56, 0x34, 0x12, 1]);
    assert_eq!(ReplaceAck::read(&out), Some(replace));
}

#[test]
fn loss_reorder_duplicates_and_late_binding_keep_one_object_until_delivery() {
    for seed in 0..16u32 {
        let source = data(1024 * 1100 + 13);
        let mut tx = Transfers::new(123);
        let mut rx = Transfers::new(123);
        tx.try_send(source.clone(), 1024, 0, 77).unwrap();
        let mut random = seed + 1;
        let mut delivered = Vec::new();
        let mut queue = Vec::new();
        let mut buffer = Vec::new();
        let mut last_progress = 0;
        for now in (0..180_000).step_by(20) {
            if now > 4000 {
                if let Some(reply) = tx.next_reply_to(now) {
                    if let Some((uid, at)) = rx.receive_reply_to(reply, now) {
                        assert_eq!(uid, 77);
                        assert!(at <= now);
                        last_progress = at;
                    }
                }
            }
            // Sustained delivery spans the old 15-second whole-chunk deadline.
            buffer.clear();
            if tx.next_data(now, 100, 1024, 0, &mut buffer) {
                random = random.wrapping_mul(1664525).wrapping_add(1013904223);
                if random % 5 != 0 {
                    queue.push(buffer.clone());
                }
            }
            for _ in 0..2 {
                if let Some(frame) = queue.pop() {
                    let h = DataHeader::read(&frame).unwrap();
                    let (bytes, progress) = rx.receive_data(h, &frame[5..], now);
                    if let Some(bytes) = bytes {
                        delivered.push(bytes);
                    }
                    if let Some((uid, at)) = progress {
                        assert_eq!(uid, 77);
                        last_progress = at;
                    }
                    let (duplicate, progress) = rx.receive_data(h, &frame[5..], now + 1);
                    assert!(duplicate.is_none());
                    assert!(progress.is_none());
                }
            }
            while let Some(ack) = rx.next_ack() {
                random = random.wrapping_mul(1664525).wrapping_add(1013904223);
                if random % 4 != 0 {
                    tx.apply_ack(&ack, now);
                }
            }
            tx.cleanup(now);
            rx.cleanup(now);
            if tx.sending_count() == 0 {
                assert!(now > 15_000);
                assert!(last_progress > 4000);
                break;
            }
        }
        assert_eq!(delivered, vec![source], "seed {seed}");
        assert_eq!((tx.sending_count(), tx.tx_bytes, rx.rx_count, rx.rx_bytes), (0, 0, 0, 0));
        rx.cleanup(300_000);
        assert!(rx.rx.is_empty());
    }
}

#[test]
fn last_before_stride_and_final_ack_loss_preserve_exact_bytes() {
    let source = data(1433 * 173 + 37);
    let mut rx = Transfers::new(8);
    for n in (0..174).rev() {
        let h = DataHeader { id: 3, block: n as u16, last: n == 173 };
        let range = n * 1433..source.len().min((n + 1) * 1433);
        let (bytes, _) = rx.receive_data(h, &source[range.clone()], n as i64);
        if n == 0 {
            assert_eq!(bytes.unwrap(), source);
        } else {
            assert!(bytes.is_none());
        }
        let (bytes, progress) = rx.receive_data(h, &source[range], 1000);
        assert!(bytes.is_none());
        assert!(progress.is_none());
    }
    let ack = rx.next_ack().unwrap();
    for n in 0..174 {
        assert_ne!(ack.flags[n / 8] & (1 << (n & 7)), 0);
    }
    assert_eq!((rx.rx_count, rx.rx_bytes), (0, 0));
}

#[test]
fn binding_without_data_duplicates_and_expired_data_do_not_fake_progress() {
    let mut rx = Transfers::new(4);
    let bind = ReplyTo { id: 7, uid: 88 };
    assert_eq!(rx.receive_reply_to(bind, 0), None);
    assert!(rx.next_ack().unwrap().reply_known);
    let h = DataHeader { id: 7, block: 0, last: false };
    assert_eq!(rx.receive_data(h, &[1; 100], 5000).1, Some((88, 5000)));
    assert_eq!(rx.receive_data(h, &[1; 100], 15000).1, None);
    assert_eq!(rx.receive_reply_to(bind, 20000), None);
    rx.cleanup(65000);
    assert_eq!(rx.rx_bytes, 0);
    assert_eq!(rx.receive_reply_to(bind, 65000), None);
    assert_eq!(rx.receive_data(DataHeader { block: 1, last: true, ..h }, &[2], 65000), (None, None));
    let mut late = Transfers::new(4);
    late.receive_data(h, &[1; 100], 5000);
    assert_eq!(late.receive_reply_to(bind, 17000), Some((88, 5000)));
    assert_eq!(late.receive_reply_to(bind, 25000), None);
}

#[test]
fn mtu_changes_and_blackhole_resume_from_prefix_with_lost_controls() {
    for blackhole in [false, true] {
        let source = data(4 * 1024 * 1024 + 13);
        let mut tx = Transfers::new(9);
        let mut rx = Transfers::new(9);
        tx.try_send(source.clone(), 8000, 0, 42).unwrap();
        let mut delivered = Vec::new();
        let mut frame = Vec::new();
        let mut replacements = 0;
        let mut lost_reply = false;
        for now in (0..120_000).step_by(5) {
            if let Some(r) = tx.next_reply_to(now) {
                rx.receive_reply_to(r, now);
            }
            for _ in 0..4 {
                frame.clear();
                let limit = if blackhole || now < 50 { 8000 } else { 1180 };
                if tx.next_data(now, 100, limit, 1180, &mut frame) && (now < 50 || frame.len() <= 1185) {
                    let h = DataHeader::read(&frame).unwrap();
                    if let Some(bytes) = rx.receive_data(h, &frame[5..], now).0 {
                        delivered.push(bytes);
                    }
                }
            }
            if let Some(r) = tx.next_replace(now, 100) {
                assert!(r.offset > 0);
                let ack = rx.receive_replace(r, now).unwrap();
                replacements += 1;
                if lost_reply {
                    tx.apply_replace_ack(ack, now);
                } else {
                    lost_reply = true;
                }
            }
            while let Some(ack) = rx.next_ack() {
                tx.apply_ack(&ack, now);
            }
            if tx.sending_count() == 0 {
                break;
            }
        }
        assert!(replacements >= 2);
        assert_eq!(delivered, vec![source]);
        assert_eq!((tx.tx_bytes, rx.rx_bytes), (0, 0));
    }
}

#[test]
fn queue_refusal_and_missing_acks_release_owned_memory() {
    let mut tx = Transfers::with_limits(5, 1, 5000);
    tx.try_send(data(4000), 1000, 0, 1).unwrap();
    assert!(tx.enqueue(Queued { cmd: 31, bytes: data(4000), request_uid: 2 }, 0).is_ok());
    assert!(tx.enqueue(Queued { cmd: 31, bytes: data(1), request_uid: 3 }, 0).is_err());
    assert!(tx.take_ready().is_none());
    let mut frame = Vec::new();
    for now in 0..100 {
        frame.clear();
        tx.next_data(now, 100, 1000, 0, &mut frame);
    }
    tx.cleanup(IDLE_MS);
    assert_eq!((tx.tx_bytes, tx.waiting_bytes, tx.sending_count()), (0, 0, 0));
    tx.cleanup(RECEIPT_MS * 2);
    assert!(tx.tx_ids.is_empty());
}

#[test]
fn budgets_pay_whole_packet_debt_and_ack_rejects_wrong_sessions() {
    let mut budget = SendBudget::default();
    let mut sent = 0;
    for now in (5..=10_000).step_by(5) {
        if budget.available(now, 262144, 1311) > 0 {
            budget.sent(8000);
            sent += 8000;
        }
    }
    assert!((sent as i64 - 2621440).abs() < 10000);
    let mut tx = Transfers::new(22);
    tx.try_send(vec![1], 100, 0, 0).unwrap();
    let mut frame = Vec::new();
    assert!(tx.next_data(0, 100, 100, 0, &mut frame));
    let mut ack = Ack { id: 0, group: 0, flags: [255; 32], session: 23, reply_known: true };
    tx.apply_ack(&ack, 1);
    assert_eq!(tx.sending_count(), 1);
    ack.session = 22;
    tx.apply_ack(&ack, 2);
    assert_eq!(tx.sending_count(), 0);
}

#[test]
fn full_u16_block_range_delivers_last_block_once() {
    let source = data(BLOCK_LIMIT);
    let mut tx = Transfers::new(7);
    let mut rx = Transfers::new(7);
    tx.try_send(source.clone(), 1, 0, 0).unwrap();
    let mut frame = Vec::new();
    for n in 0..BLOCK_LIMIT {
        frame.clear();
        assert!(tx.next_data(n as i64, 100, 1, 0, &mut frame));
        let h = DataHeader::read(&frame).unwrap();
        assert_eq!(usize::from(h.block), n);
        let (bytes, _) = rx.receive_data(h, &frame[5..], n as i64);
        if n == BLOCK_LIMIT - 1 {
            assert!(h.last);
            assert_eq!(bytes.unwrap(), source);
            assert!(rx.receive_data(h, &frame[5..], n as i64 + 1).0.is_none());
        } else {
            assert!(bytes.is_none());
        }
        while let Some(ack) = rx.next_ack() {
            tx.apply_ack(&ack, n as i64);
        }
    }
    assert_eq!((tx.tx_bytes, tx.sending_count(), rx.rx_bytes, rx.rx_count), (0, 0, 0, 0));
}

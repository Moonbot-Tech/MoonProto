use super::*;

#[test]
fn ordered_completion_transfers_the_fragment_buffer() {
    let mut sliced = SlicedData::new(9, 2);
    sliced.receive_piece(0, &[31, 1]);
    sliced.receive_piece(1, &[]);
    sliced.receive_piece(1, &[99]); // A duplicate cannot replace an empty first arrival.
    sliced.receive_piece(2, &[2, 3]);
    let ptr = sliced.block_payloads.as_ptr();
    let (cmd, payload) = sliced.assemble().unwrap();
    assert_eq!(cmd, 31);
    assert_eq!(payload.as_ptr(), ptr.wrapping_add(1));
    assert_eq!(&*payload, &[1, 2, 3]);
}

#[test]
fn slice_header_and_ack_use_private_wire_structs() {
    assert_eq!(std::mem::size_of::<WireSliceHeader>(), 4);
    assert_eq!(SLICE_HEADER_SIZE, 4);
    assert_eq!(std::mem::size_of::<WireSlicedAck>(), 38);
    assert_eq!(ACK256_WIRE_SIZE, 38);

    let header = SliceHeader {
        datagram_num: 0x1234,
        block_num: 5,
        max_block_num: 9,
    };
    let mut header_bytes = Vec::new();
    header.write_to(&mut header_bytes);
    assert_eq!(header_bytes, vec![0x34, 0x12, 5, 9]);
    let parsed = SliceHeader::from_bytes(&header_bytes).expect("valid TMoonProtoSliceHeader");
    assert_eq!(parsed.datagram_num, 0x1234);
    assert_eq!(parsed.block_num, 5);
    assert_eq!(parsed.max_block_num, 9);

    let mut flags = [0u8; 32];
    flags[0] = 0b0000_0011;
    flags[31] = 0x80;
    let ack = build_ack_bytes(&flags, 0xABCD, 0x1122_3344);
    assert_eq!(&ack[0..32], &flags);
    assert_eq!(&ack[32..34], &0xABCDu16.to_le_bytes());
    assert_eq!(&ack[34..38], &0x1122_3344u32.to_le_bytes());
    let (parsed_flags, parsed_datagram, parsed_session) =
        parse_ack_bytes(&ack).expect("valid ACK256");
    assert_eq!(parsed_flags, flags);
    assert_eq!(parsed_datagram, 0xABCD);
    assert_eq!(parsed_session, 0x1122_3344);
}

#[test]
fn single_block_datagram() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(10000);

    // Single block: SliceHeader(dgram=1, block=0, max=0) + cmd(0x0A) + data
    let payload = vec![
        0x01, 0x00, // datagram_num = 1
        0x00, // block_num = 0
        0x00, // max_block_num = 0 (1 block total)
        0x0A, // cmd byte
        0xDE, 0xAD, // data
    ];

    let (assembled, _ack) = recv.on_new_sliced(&payload);
    let (datagram_num, cmd, data, _, _) = assembled.unwrap();
    assert_eq!(datagram_num, 1);
    assert_eq!(cmd, 0x0A);
    assert_eq!(data, vec![0xDE, 0xAD]);
    assert!(
            recv.receiving.contains_key(&datagram_num),
            "TMoonProtoClient.OnNewSliced returns the completed object; BaseNet.OnNewSliced removes it after DataReadInt"
        );
    recv.receiving.remove(&datagram_num);
}

#[test]
fn multi_block_datagram() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(10000);

    // Block 1 arrives first
    let block1 = vec![
        0x05, 0x00, // datagram_num = 5
        0x01, // block_num = 1
        0x01, // max_block_num = 1 (2 blocks total)
        0xBB, 0xCC, // data
    ];
    let (assembled, _) = recv.on_new_sliced(&block1);
    assert!(assembled.is_none()); // not complete yet

    // Block 0 arrives
    let block0 = vec![
        0x05, 0x00, // datagram_num = 5
        0x00, // block_num = 0
        0x01, // max_block_num = 1
        0x1C, // cmd byte
        0xAA, // data
    ];
    let (assembled, _) = recv.on_new_sliced(&block0);
    let (datagram_num, cmd, data, _, _) = assembled.unwrap();
    assert_eq!(datagram_num, 5);
    assert_eq!(cmd, 0x1C);
    assert_eq!(data, vec![0xAA, 0xBB, 0xCC]);
    assert!(recv.receiving.contains_key(&datagram_num));
    recv.receiving.remove(&datagram_num);
}

#[test]
fn completed_datagram_is_returned_only_once_before_caller_removes_it() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(10000);

    let payload = vec![
        0x09, 0x00, // datagram_num = 9
        0x00, // block_num = 0
        0x00, // max_block_num = 0
        0x0A, // cmd byte
        0xDE, 0xAD,
    ];

    let (assembled, ack) = recv.on_new_sliced(&payload);
    assert!(assembled.is_some());
    assert_eq!(ack[0] & 0x01, 0x01);
    assert!(recv.receiving.contains_key(&9));

    let (duplicate_assembled, duplicate_ack) = recv.on_new_sliced(&payload);
    assert!(
            duplicate_assembled.is_none(),
            "after a complete datagram was returned once, duplicate pieces must not queue a second DataReadInt"
        );
    assert_eq!(duplicate_ack[0] & 0x01, 0x01);
    assert!(recv.receiving.contains_key(&9));
}

#[test]
// parity: MoonBot MoonProtoIntStruct.pas:TMoonProtoClient.OnNewSliced
fn duplicate_after_completed_datagram_gets_full_ack() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(10000);

    let block0 = vec![
        0x09, 0x00, // datagram_num = 9
        0x00, // block_num = 0
        0x03, // max_block_num = 3
        0x0A, // cmd byte
        0xAA,
    ];
    let block1 = vec![0x09, 0x00, 0x01, 0x03, 0xBB];
    let block2 = vec![0x09, 0x00, 0x02, 0x03, 0xCC];
    let block3 = vec![0x09, 0x00, 0x03, 0x03, 0xDD];

    assert!(recv.on_new_sliced(&block0).0.is_none());
    assert!(recv.on_new_sliced(&block1).0.is_none());
    assert!(recv.on_new_sliced(&block2).0.is_none());
    assert!(recv.on_new_sliced(&block3).0.is_some());
    assert!(
        recv.receiving.contains_key(&9),
        "Rust keeps the completed datagram until caller runs DataReadInt and removes it"
    );

    let (duplicate_assembled, duplicate_ack) = recv.on_new_sliced(&block1);

    assert!(duplicate_assembled.is_none());
    assert!(
        duplicate_ack[..32].iter().all(|byte| *byte == 0xFF),
        "Delphi would already have removed Receiving, so the next duplicate hits ACK.SetAllFlags"
    );
    assert_eq!(&duplicate_ack[32..34], &9u16.to_le_bytes());
}

#[test]
fn non_duplicate_block_after_completed_datagram_does_not_mutate_receiver() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(10000);

    let complete_block0 = vec![
        0x37, 0x00, // datagram_num = 55
        0x00, // block_num = 0
        0x00, // max_block_num = 0, so one received block completes the datagram
        0xAA, 0xBB,
    ];
    let later_block_same_datagram = vec![
        0x37, 0x00, // datagram_num = 55
        0x08, // a different block before Rust caller removed Receiving
        0x00, 0xBB,
    ];

    assert!(recv.on_new_sliced(&complete_block0).0.is_some());
    let before_blocks = recv
        .receiving
        .get(&55)
        .expect("completed datagram stays until caller removal")
        .received_count;

    let (assembled, ack) = recv.on_new_sliced(&later_block_same_datagram);

    assert!(assembled.is_none());
    assert!(ack[..32].iter().all(|byte| *byte == 0xFF));
    assert_eq!(
        recv.receiving.get(&55).unwrap().received_count,
        before_blocks,
        "after completion Rust must emulate Delphi post-removal path without adding later pieces"
    );
}

#[test]
// parity: MoonBot MoonProtoIntStruct.pas:TMoonProtoClient.OnNewSliced
fn block_num_above_max_is_dropped_without_ack_bit() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(10000);

    let payload = vec![
        0x21, 0x00, // datagram_num = 33
        0x07, // block_num = 7 (malformed: greater than MaxBlockNum)
        0x00, // max_block_num = 0 (one block total)
        0xAA, 0xBB,
    ];

    let (assembled, ack) = recv.on_new_sliced(&payload);
    assert!(assembled.is_none());
    assert_eq!(ack[0] & (1 << 7), 0);
    assert!(
        recv.receiving.contains_key(&33),
        "OnNewSliced creates the datagram entry before Delphi ReceivedPiece drops the invalid block"
    );
    assert_eq!(
        recv.receiving.get(&33).unwrap().received_count,
        0,
        "invalid BlockNum must not mutate piece state"
    );
}

#[test]
fn accepts_full_256_block_datagram() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(10000);

    let datagram = 0x1234u16;
    for block_num in 1u8..=255 {
        let payload = vec![
            (datagram & 0xFF) as u8,
            (datagram >> 8) as u8,
            block_num,
            255,
            block_num,
        ];
        let (assembled, ack) = recv.on_new_sliced(&payload);
        assert!(assembled.is_none());
        if block_num == 255 {
            assert_eq!(ack[31] & 0x80, 0x80);
        }
    }

    let block0 = vec![
        (datagram & 0xFF) as u8,
        (datagram >> 8) as u8,
        0,
        255,
        0x1C,
        0,
    ];
    let (assembled, ack) = recv.on_new_sliced(&block0);
    let (datagram_num, cmd, data, _dup_count, blocks_count) = assembled.unwrap();

    assert_eq!(datagram_num, datagram);
    assert_eq!(cmd, 0x1C);
    assert_eq!(blocks_count, 256);
    assert_eq!(data.len(), 256);
    assert_eq!(data[0], 0);
    assert_eq!(data[255], 255);
    assert!(ack[..32].iter().all(|byte| *byte == 0xFF));
    assert_eq!(&ack[32..34], &datagram.to_le_bytes());
    assert!(recv.receiving.contains_key(&datagram_num));
    recv.receiving.remove(&datagram_num);
}

#[test]
// parity: MoonBot MoonProtoIntStruct.pas:TMoonProtoClient.OnNewSliced
fn first_block_num_above_max_is_not_received() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(10000);

    let payload = vec![
        0x37, 0x00, // datagram_num = 55
        0x01, // block_num = 1
        0x00, // max_block_num = 0 (BlocksCount = 1)
        0xAA, 0xBB,
    ];

    let (assembled, ack) = recv.on_new_sliced(&payload);
    assert!(
        assembled.is_none(),
        "Delphi ReceivedPiece exits before adding BlockNum >= BlocksCount"
    );
    assert_eq!(ack[0] & 0b0000_0010, 0);
    assert_eq!(&ack[32..34], &55u16.to_le_bytes());
    assert!(recv.receiving.contains_key(&55));
    assert_eq!(recv.receiving.get(&55).unwrap().received_count, 0);
    recv.receiving.remove(&55);
}

#[test]
fn first_datagram_before_duplicate_window_is_new() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(5000);

    let payload = vec![
        0x04, 0x00, // datagram_num = 4
        0x00, // block_num = 0
        0x00, // max_block_num = 0
        0x1F, // cmd byte
        0xAA, 0xBB,
    ];

    let (assembled, _ack) = recv.on_new_sliced(&payload);
    let (datagram_num, cmd, data, _dup_count, blocks_count) = assembled
        .expect("first ever datagram must be accepted even during first 9s after Client::new");

    assert_eq!(datagram_num, 4);
    assert_eq!(cmd, 0x1F);
    assert_eq!(data, vec![0xAA, 0xBB]);
    assert_eq!(blocks_count, 1);
    assert!(recv.receiving.contains_key(&datagram_num));
    recv.receiving.remove(&datagram_num);
}

#[test]
fn incoming_sliced_datagrams_are_not_capped() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(10000);

    for datagram in 0u16..300 {
        let payload = vec![
            (datagram & 0xFF) as u8,
            (datagram >> 8) as u8,
            1,
            1,
            datagram as u8,
        ];
        let (assembled, _) = recv.on_new_sliced(&payload);
        assert!(assembled.is_none());
    }

    assert_eq!(recv.receiving.len(), 300);

    let block0 = vec![0, 0, 0, 1, 0x1C, 0xAA];
    let (assembled, _) = recv.on_new_sliced(&block0);
    let (datagram_num, cmd, data, _dup_count, blocks_count) =
        assembled.expect("oldest incomplete datagram must not be evicted by a Rust-only cap");

    assert_eq!(datagram_num, 0);
    assert_eq!(cmd, 0x1C);
    assert_eq!(blocks_count, 2);
    assert_eq!(data, vec![0xAA, 0x00]);
    assert!(recv.receiving.contains_key(&datagram_num));
}

#[test]
// parity: MoonBot MoonProtoIntStruct.pas:TMoonProtoClient.ClearOldReceiving
fn expired_incomplete_datagram_is_not_acknowledged_as_complete() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(10000);

    let stale_block1 = vec![42, 0, 1, 1, 0xBB];
    let (assembled, _) = recv.on_new_sliced(&stale_block1);
    assert!(assembled.is_none());
    assert_eq!(recv.receiving.len(), 1);

    recv.set_last_online(70000);
    recv.clear_old();
    assert_eq!(recv.receiving.len(), 1, "exactly one minute still retains the assembly");
    recv.set_last_online(70001);
    recv.clear_old();
    assert!(recv.receiving.is_empty());

    let late_block0 = vec![42, 0, 0, 1, 0x1C, 0xAA];
    let (assembled, ack) = recv.on_new_sliced(&late_block0);

    assert!(assembled.is_none());
    assert_eq!(recv.receiving.len(), 1);
    assert_eq!(ack[0], 1, "only the late block is now held");
    assert!(ack[1..32].iter().all(|byte| *byte == 0));
    assert_eq!(&ack[32..34], &42u16.to_le_bytes());
    assert!(recv.on_new_sliced(&stale_block1).0.is_some(), "both pieces are required again");
}

#[test]
// parity: MoonBot MoonProtoIntStruct.pas:TMoonProtoClient.DoCleanUp
fn do_cleanup_runs_on_reader_packet_cadence() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(10000);
    recv.do_cleanup();

    let stale_block1 = vec![42, 0, 1, 1, 0xBB];
    let (assembled, _) = recv.on_new_sliced(&stale_block1);
    assert!(assembled.is_none());
    assert_eq!(recv.receiving.len(), 1);

    recv.set_last_online(14999);
    recv.do_cleanup();
    assert_eq!(
        recv.receiving.len(),
        1,
        "Delphi DoCleanUp is throttled by abs(LastCleanedReceived - LastOnline) > 5000"
    );

    recv.set_last_online(70000);
    recv.do_cleanup();
    assert_eq!(recv.receiving.len(), 1);
    recv.set_last_online(75000);
    recv.do_cleanup();
    assert_eq!(recv.receiving.len(), 1, "cleanup cadence remains greater than five seconds");
    recv.set_last_online(75001);
    recv.do_cleanup();
    assert!(
        recv.receiving.is_empty(),
        "accepted reader packets drive ClearOldReceiving before command-specific handling"
    );
}

#[test]
fn completion_window_starts_after_the_last_block_and_duplicates_do_not_refresh_it() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(0);
    assert!(recv.on_new_sliced(&[0, 0, 0, 1, 31, 10]).0.is_none());
    recv.set_last_online(59_000);
    recv.do_cleanup();
    assert!(recv.on_new_sliced(&[0, 0, 1, 1, 20]).0.is_some());
    recv.receiving.remove(&0);
    recv.set_last_online(68_000);
    let (complete, ack) = recv.on_new_sliced(&[0, 0, 0, 1, 31, 10]);
    assert!(complete.is_none());
    assert_eq!(&ack[..32], &[0xFF; 32]);
    recv.set_last_online(68_001);
    let (complete, ack) = recv.on_new_sliced(&[0, 0, 0, 1, 31, 10]);
    assert!(complete.is_none());
    assert_eq!(ack[0], 1, "window expires from completion, not the last duplicate");
    assert_eq!(recv.receiving.len(), 1);
}

#[test]
fn completion_at_zero_is_distinct_from_an_empty_slot_and_reset_clears_both_states() {
    let mut recv = SlicingReceiver::new();
    let packet = [0, 0, 0, 0, 31, 10];
    assert!(recv.on_new_sliced(&packet).0.is_some());
    recv.receiving.remove(&0);
    let (complete, ack) = recv.on_new_sliced(&packet);
    assert!(complete.is_none());
    assert_eq!(&ack[..32], &[0xFF; 32]);
    recv.on_new_sliced(&[1, 0, 0, 1, 31, 10]);
    recv.reset_session();
    assert!(recv.receiving.is_empty());
    assert!(recv.on_new_sliced(&packet).0.is_some());
}

#[test]
fn complete_ring_aliases_do_not_claim_delivery_or_replace_active_assemblies() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(1000);
    assert!(recv.on_new_sliced(&[0, 0, 0, 0, 31, 10]).0.is_some());
    recv.receiving.remove(&0);
    // 4096 shares slot zero, but is a different full number.
    let (complete, ack) = recv.on_new_sliced(&[0, 16, 0, 1, 31, 20]);
    assert!(complete.is_none());
    assert_eq!(ack[0], 1);
    assert_eq!(&recv.on_new_sliced(&[0, 0, 0, 0, 31, 10]).1[..32], &[0xFF; 32],
        "incomplete aliases must not evict completed marks");
    assert!(recv.on_new_sliced(&[0, 16, 1, 1, 30]).0.is_some());
    recv.receiving.remove(&4096);
    assert!(recv.on_new_sliced(&[0, 0, 0, 0, 31, 10]).0.is_some(),
        "a completed alias evicts the old mark within the existing ring limit");
    recv.receiving.remove(&0);

    recv.on_new_sliced(&[7, 0, 0, 2, 31, 10]);
    assert!(recv.on_new_sliced(&[7, 16, 0, 0, 31, 90]).0.is_some());
    recv.receiving.remove(&4103);
    recv.on_new_sliced(&[7, 0, 1, 2, 20]);
    let (_, _, bytes, _, _) = recv.on_new_sliced(&[7, 0, 2, 2, 30]).0.unwrap();
    assert_eq!(&*bytes, &[10, 20, 30]);
}

#[test]
fn only_new_valid_blocks_extend_idle_lifetime_and_rollback_uses_absolute_delta() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(1000);
    recv.on_new_sliced(&[1, 0, 0, 1, 31, 10]);
    recv.set_last_online(60_000);
    recv.on_new_sliced(&[1, 0, 0, 1, 31, 99]); // duplicate payload cannot replace the first arrival
    recv.on_new_sliced(&[1, 0, 2, 1, 99]); // invalid block
    assert_eq!(recv.receiving[&1].last_progress_ms, 1000);
    recv.set_last_online(61_001);
    recv.do_cleanup();
    assert!(recv.receiving.is_empty());

    recv.set_last_online(200_000);
    recv.on_new_sliced(&[2, 0, 0, 1, 31, 10]);
    recv.set_last_online(139_999);
    recv.do_cleanup();
    assert!(recv.receiving.is_empty());
}

#[test]
fn changed_block_count_replaces_only_the_matching_incomplete_assembly() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(1000);
    recv.on_new_sliced(&[22, 0, 0, 2, 31, 10]);
    let (complete, ack) = recv.on_new_sliced(&[22, 0, 1, 1, 20]);
    assert!(complete.is_none());
    assert_eq!(ack[0], 2);
    let (_, _, bytes, _, _) = recv.on_new_sliced(&[22, 0, 0, 1, 31, 30]).0.unwrap();
    assert_eq!(&*bytes, &[30, 20]);
}

#[test]
fn progress_epoch_counts_unique_blocks_and_survives_session_reset() {
    let mut recv = SlicingReceiver::new();
    recv.set_last_online(10000);
    let block = vec![7, 0, 0, 1, 0x1C, 0xAA];

    let _ = recv.on_new_sliced(&block);
    assert_eq!(recv.progress_epoch(), 1);
    assert_eq!(
        recv.progress_snapshot(),
        SlicedReceiveProgress {
            unique_blocks: 1,
            unique_payload_bytes: 2,
            duplicate_blocks: 0,
            active_transfers: 1,
            active_received_blocks: 1,
            active_expected_blocks: 2,
            last_progress_ms: Some(10000),
        }
    );

    let _ = recv.on_new_sliced(&block);
    assert_eq!(
        recv.progress_epoch(),
        1,
        "a duplicate block is traffic, not useful init progress"
    );
    assert_eq!(recv.progress_snapshot().duplicate_blocks, 1);

    recv.reset_session();
    assert_eq!(recv.progress_epoch(), 1);
    assert!(recv.receiving.is_empty());
    assert_eq!(
        recv.progress_snapshot(),
        SlicedReceiveProgress {
            unique_blocks: 1,
            unique_payload_bytes: 2,
            duplicate_blocks: 1,
            active_transfers: 0,
            active_received_blocks: 0,
            active_expected_blocks: 0,
            last_progress_ms: Some(10000),
        }
    );
}

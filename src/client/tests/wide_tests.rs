use super::*;
use crate::events::{Event, EventDispatcher};
use crate::protocol::wide;
use crate::transport::{outer_light_crypt, MacContext, ServerMsgHeader, TRANSPORT_VER};

fn client_pair() -> (UdpSocket, Client) {
    let server = UdpSocket::bind("127.0.0.1:0").unwrap();
    server.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    let mut client = Client::new(ClientConfig::new("127.0.0.1", server.local_addr().unwrap().port(), [3; 16], [7; 16]));
    client.transport.socket = Some(UdpSocket::bind("127.0.0.1:0").unwrap());
    client.authorized = true;
    client.testing_set_domain_ready(true);
    client.encode_cipher = Some(crypto::cipher_from_key(&[3; 16]));
    client.recv.data_read_state.set_decode_cipher(crypto::cipher_from_key(&[3; 16]));
    client.ack_session32_value = 0x12345678;
    (server, client)
}

fn encrypted(cmd: Command, msg: u64, data: &[u8]) -> Vec<u8> {
    let mut plain = vec![0; 2];
    plain.extend_from_slice(&msg.to_le_bytes());
    plain.extend_from_slice(&[cmd.to_byte(), 0]);
    plain.extend_from_slice(data);
    crypto::encrypt_with_cipher(&crypto::cipher_from_key(&[3; 16]), &plain, &[])
}

fn packet(client: &Client, cmd: Command, session: u32, data: &[u8]) -> Vec<u8> {
    let mut wire =
        ServerMsgHeader { rnd: 7, checksum: session, ver: TRANSPORT_VER, cmd: cmd.to_byte() }.to_bytes().to_vec();
    wire.extend_from_slice(data);
    let mac = &client.transport.mac_ctx;
    let checksum = mac.mac(&wire);
    wire[1..5].copy_from_slice(&checksum.to_le_bytes());
    outer_light_crypt(&mut wire, mac.obf_key());
    wire
}

fn route(client: &mut Client, mode: &mut RunMode<'_>, cmd: Command, data: &[u8], now: i64) {
    let mut wait = Duration::ZERO;
    assert!(ProtocolCore { client }.route_command(
        cmd.to_byte(),
        data.to_vec(),
        data.len() as u64,
        0,
        now,
        mode,
        &mut wait
    ));
}

#[test]
fn wide_mac_all_five_frames_are_bound_to_hard_session_both_directions() {
    let (_server, mut client) = client_pair();
    for cmd in
        [Command::WideData, Command::WideACK, Command::WideReplace, Command::WideReplaceAck, Command::WideReplyTo]
    {
        let payload = [1, 2, 3, 4, 5];
        let wire = packet(&client, cmd, client.ack_session32_value, &payload);
        for tag in [0, client.ack_session32_value ^ 1] {
            assert!(crate::transport::transport_unpack_with_mac(&client.transport.mac_ctx, &wire, 0, tag).is_none());
        }
        let (hdr, decoded) = crate::transport::transport_unpack_with_mac(
            &client.transport.mac_ctx,
            &wire,
            0,
            client.ack_session32_value,
        )
        .unwrap();
        assert_eq!(hdr.cmd, cmd.to_byte());
        assert_eq!(&*decoded, &payload);
        let mut wire = Vec::new();
        crate::transport::pack_client_packet(
            &mut wire,
            &client.transport.mac_ctx,
            cmd.to_byte(),
            client.cfg.client_id,
            &payload,
            0,
            &mut client.transport.transport_mode_state,
            client.ack_session32_value,
        );
        outer_light_crypt(&mut wire, client.transport.mac_ctx.obf_key());
        let saved = u32::from_le_bytes(wire[1..5].try_into().unwrap());
        wire[1..5].copy_from_slice(&client.ack_session32_value.to_le_bytes());
        assert_eq!(saved, client.transport.mac_ctx.mac(&wire));
        wire[1..5].fill(0);
        assert_ne!(saved, client.transport.mac_ctx.mac(&wire));
    }
}

#[test]
fn wide_runtime_delivers_slow_encrypted_message_once_and_reports_only_its_data_time() {
    let (_server, mut client) = client_pair();
    let (uid, _rx, progress) = client.api_request_candles_data_async_registered();
    let (_, _, foreign_progress) = client.api_request_market_history_async_registered("BTCUSDT", EngineMethod::RequestMarketHistory, false);
    let mut dispatcher = EventDispatcher::new();
    let mut mode = RunMode::new(&mut dispatcher);
    let expected = vec![0x5a; 4096];
    let wire = encrypted(Command::Data, wide::MSG_BIT | 1, &expected);
    let mut frame = Vec::new();
    for (i, chunk) in wire.chunks(200).enumerate() {
        frame.clear();
        wide::DataHeader { id: 7, block: i as u16, last: (i + 1) * 200 >= wire.len() }.write(&mut frame);
        frame.extend_from_slice(chunk);
        let now = i as i64 * 1000;
        route(&mut client, &mut mode, Command::WideData, &frame, now);
        if i == 8 {
            let mut bind = Vec::new();
            wide::ReplyTo { id: 7, uid }.write(&mut bind);
            route(&mut client, &mut mode, Command::WideReplyTo, &bind, now + 500);
            assert_eq!(progress.fragment_at(), Some(now as u64));
            route(&mut client, &mut mode, Command::WideReplyTo, &bind, now + 900);
            assert_eq!(progress.fragment_at(), Some(now as u64));
        }
        let before = progress.fragment_at();
        route(&mut client, &mut mode, Command::WideData, &frame, now + 950);
        assert_eq!(progress.fragment_at(), before);
        assert_eq!(foreign_progress.fragment_at(), None);
    }
    let events = mode.dispatcher.take_queued_events();
    let raw: Vec<_> = events
        .into_iter()
        .filter_map(|event| match event {
            Event::Raw { cmd, payload } => Some((cmd, payload)),
            _ => None,
        })
        .collect();
    assert_eq!(raw.len(), 1);
    assert_eq!(raw[0].0, Command::Data);
    assert_eq!(raw[0].1.as_ref(), expected);
}

#[test]
fn report_chart_wide_progress_survives_slow_delivery_and_late_binding_with_or_without_compression() {
    for compressed in [false, true] {
        let (_server, mut client) = client_pair();
        let mut dispatcher = EventDispatcher::new();
        let (reply, result) = std::sync::mpsc::channel();
        let (other_reply, other) = std::sync::mpsc::channel();
        dispatcher.report_charts.begin(42, -7, reply, client._start);
        dispatcher.report_charts.begin(43, -7, other_reply, client._start);
        let mut mode = RunMode::new(&mut dispatcher);
        let mut page = vec![62, 4, 0];
        page.extend_from_slice(&42u64.to_le_bytes());
        page.extend_from_slice(&[0, 0, 1, 0, 1, 0, 200]);
        page.extend_from_slice(&2000u32.to_le_bytes());
        page.extend((0..2000).map(|i| (i % 251) as u8)); // Unknown section is safely skipped.
        let (cmd, body) = if compressed { Client::maybe_compress(Command::Order.to_byte(), &page) }
            else { (Command::Order.to_byte(), std::borrow::Cow::Borrowed(page.as_slice())) };
        assert_eq!(cmd & COMPRESSED_FLAG != 0, compressed);
        let mut plain = vec![0, 0];
        plain.extend_from_slice(&(wide::MSG_BIT | 1).to_le_bytes());
        plain.extend_from_slice(&[cmd, 0]);
        plain.extend_from_slice(&body);
        let wire = crypto::encrypt_with_cipher(&crypto::cipher_from_key(&[3; 16]), &plain, &[]);
        let block_size = (wire.len() / 20).max(1);
        for (i, part) in wire.chunks(block_size).enumerate() {
            let now = i as i64 * 1000;
            let mut frame = Vec::new();
            wide::DataHeader { id: 7, block: i as u16, last: (i + 1) * block_size >= wire.len() }.write(&mut frame);
            frame.extend_from_slice(part);
            route(&mut client, &mut mode, Command::WideData, &frame, now);
            if i == 8 {
                let mut bind = Vec::new();
                wide::ReplyTo { id: 7, uid: 42 }.write(&mut bind);
                route(&mut client, &mut mode, Command::WideReplyTo, &bind, now + 500);
            }
            route(&mut client, &mut mode, Command::WideData, &frame, now + 900);
            mode.dispatcher.report_charts.tick(client._start + Duration::from_millis(now as u64 + 950));
        }
        let chart = result.try_recv().unwrap().unwrap();
        assert_eq!(chart.report_uid, -7);
        assert!(chart.trades.is_none());
        assert_eq!(other.try_recv().unwrap(), Err(crate::ReportChartError::TimedOut));
        assert!(result.try_recv().is_err());
    }
}

#[test]
fn report_chart_repeated_wide_fragments_and_reply_to_do_not_keep_it_alive() {
    let (_server, mut client) = client_pair();
    let mut dispatcher = EventDispatcher::new();
    let (reply, result) = std::sync::mpsc::channel();
    dispatcher.report_charts.begin(42, 1, reply, client._start);
    let mut mode = RunMode::new(&mut dispatcher);
    let mut bind = Vec::new();
    wide::ReplyTo { id: 7, uid: 42 }.write(&mut bind);
    let mut frame = Vec::new();
    wide::DataHeader { id: 7, block: 0, last: false }.write(&mut frame);
    frame.extend_from_slice(&[7; 40]);
    route(&mut client, &mut mode, Command::WideData, &frame, 1000);
    route(&mut client, &mut mode, Command::WideReplyTo, &bind, 1000);
    let limit = crate::api_pending::DEFAULT_PENDING_TIMEOUT_MS;
    route(&mut client, &mut mode, Command::WideData, &frame, limit);
    route(&mut client, &mut mode, Command::WideReplyTo, &bind, limit);
    mode.dispatcher.report_charts.tick(client._start + Duration::from_millis((limit + 1000) as u64));
    assert_eq!(result.try_recv().unwrap(), Err(crate::ReportChartError::TimedOut));
}

#[test]
fn wide_replay_namespace_survives_ordinary_traffic_but_rejects_wrong_path() {
    let cipher = crypto::cipher_from_key(&[3; 16]);
    let wire = encrypted(Command::Data, wide::MSG_BIT | 1, b"old wide data");
    let mut ordinary = Slider::new();
    let mut wide_slider = Slider::new();
    ordinary.check_revd(20_000);
    assert!(crypted::decrypt_command_owned(&cipher, wire.clone().into(), &mut ordinary).is_none());
    let (_, data, _) =
        crypted::decrypt_command_owned_on_path(&cipher, wire.clone().into(), &mut wide_slider, true).unwrap();
    assert_eq!(&*data, b"old wide data");
    assert!(crypted::decrypt_command_owned_on_path(&cipher, wire.into(), &mut wide_slider, true).is_none());
    let ordinary_wire = encrypted(Command::Data, 20_001, b"ordinary");
    assert!(
        crypted::decrypt_command_owned_on_path(&cipher, ordinary_wire.clone().into(), &mut wide_slider, true).is_none()
    );
    assert!(crypted::decrypt_command_owned(&cipher, ordinary_wire.into(), &mut ordinary).is_some());
}

#[test]
fn full_wide_queue_reports_local_candles_refusal_instead_of_a_network_timeout() {
    let (_server, mut client) = client_pair();
    let mut transfers = wide::Transfers::new(client.ack_session32_value);
    for _ in 0..128 {
        assert!(transfers.enqueue(wide::Queued { cmd: Command::API.to_byte(), bytes: vec![1], request_uid: 0 }, 0).is_ok());
    }
    client.transport.wide = Some(Box::new(transfers));
    let (uid, rx, _) = client.api_request_candles_data_async_registered();
    let (mut queued, _, _) = client.take_send_queues_for_test();
    ProtocolCore { client: &mut client }.enqueue_wide(&mut queued[0], 1);
    assert!(rx.try_recv().unwrap().unwrap_err().contains("local Wide outgoing queue"));
    assert!(!client.pending_api.pending_candles.contains_key(&uid));
}

#[test]
fn v2_requests_use_wide_even_when_small_and_wait_for_authorization() {
    let (server, mut client) = client_pair();
    client.authorized = false;
    client.ack_session32_value = 0;
    client.api_request_candles_data_async_registered();
    client.api_request_market_history_async_registered("TEST", EngineMethod::RequestMarketHistory, false);
    client.api_request_market_history_async_registered("TEST", EngineMethod::RequestServerChart, false);
    assert!(client.send_order_lines_request(123, Some("TEST")));
    let (queued, high, low) = client.take_send_queues_for_test();
    assert!(high.is_empty() && low.is_empty());
    assert_eq!(queued.len(), 4);
    assert!(queued.iter().all(|item| item.priority == SendPriority::Wide));
    assert_eq!(queued.iter().map(|item| item.data[0]).collect::<Vec<_>>(), [5, 6, 6, 59]);
    // Exercise the transport with the same typed registry through fresh requests.
    client.api_request_candles_data_async_registered();
    ProtocolCore { client: &mut client }.copy_send_ack_and_check_sening_data(1000);
    let wide = client.transport.wide.as_ref().unwrap();
    assert_eq!(wide.sending_count(), 1);
    client.server_token = 88;
    client.refresh_ack_session32();
    client.authorized = true;
    ProtocolCore { client: &mut client }.copy_send_ack_and_check_sening_data(1005);
    let mut wire = [0; 2048];
    let n = server.recv(&mut wire).unwrap();
    let ctx = MacContext::new(&client.cfg.mac_key);
    outer_light_crypt(&mut wire[..n], ctx.obf_key());
    assert_eq!(wire[6], Command::WideData.to_byte());
    ProtocolCore { client: &mut client }.apply_need_hello_again(5000);
    ProtocolCore { client: &mut client }.apply_fine_auth_done();
    assert_eq!(client.transport.wide.as_ref().unwrap().sending_count(), 1);
    client.full_reset();
    assert!(client.transport.wide.is_none());
}

#[test]
fn wide_partial_receive_survives_rebind_and_hard_reset_rejects_old_mac() {
    let (_server, mut client) = client_pair();
    let mut dispatcher = EventDispatcher::new();
    let mut mode = RunMode::new(&mut dispatcher);
    let wire = encrypted(Command::Data, wide::MSG_BIT | 1, &[0x5a; 200]);
    let mut first = Vec::new();
    wide::DataHeader { id: 8, block: 0, last: false }.write(&mut first);
    first.extend_from_slice(&wire[..100]);
    route(&mut client, &mut mode, Command::WideData, &first, 1000);
    ProtocolCore { client: &mut client }.apply_need_hello_again(5000);
    ProtocolCore { client: &mut client }.apply_fine_auth_done();
    for (i, part) in wire[100..].chunks(100).enumerate() {
        let mut frame = Vec::new();
        wide::DataHeader { id: 8, block: (i + 1) as u16, last: (i + 2) * 100 >= wire.len() }.write(&mut frame);
        frame.extend_from_slice(part);
        route(&mut client, &mut mode, Command::WideData, &frame, 6000);
    }
    assert_eq!(mode.dispatcher.take_queued_events().iter().filter(|e| matches!(e, Event::Raw { .. })).count(), 1);
    let old = packet(&client, Command::WideData, client.ack_session32_value, &first);
    ProtocolCore { client: &mut client }.apply_want_new_hello();
    assert!(client.transport.wide.is_none());
    client.server_token = 77;
    client.refresh_ack_session32();
    assert!(crate::transport::transport_unpack_with_mac(
        &client.transport.mac_ctx,
        &old,
        0,
        client.ack_session32_value
    )
    .is_none());
}

use super::*;
use crate::events::{Event, EventDispatcher};
use crate::transport::{
    outer_light_crypt, ClientMsgHeader, MacContext, ServerMsgHeader, CLIENT_HDR_SIZE, TRANSPORT_VER,
};

static ERR_EMU_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub(super) struct ErrEmuTestGuard {
    _lock: std::sync::MutexGuard<'static, ()>,
}

impl Drop for ErrEmuTestGuard {
    fn drop(&mut self) {
        set_err_emu(0);
    }
}

pub(super) fn err_emu_test_guard() -> ErrEmuTestGuard {
    let guard = ERR_EMU_TEST_LOCK.lock().unwrap();
    set_err_emu(0);
    ErrEmuTestGuard { _lock: guard }
}

fn dummy_cfg_for_server(server_addr: SocketAddr) -> ClientConfig {
    ClientConfig {
        server_ip: server_addr.ip().to_string(),
        server_port: server_addr.port(),
        master_key: [0; 16],
        mac_key: [0x11; 16],
        transport_mode: TransportMode::V0,
        client_id: 0x1234_5678_9ABC_DEF0,
        application: Default::default(),
        ntp_host: None,
        refresh: RefreshConfig::default(),
        market_history: crate::state::MarketHistorySizing::default(),
        allow_trade_aggregation: 0,
    }
}

fn pack_server_packet(mac_key: &MoonKey, cmd: Command, payload: &[u8]) -> Vec<u8> {
    let hdr = ServerMsgHeader {
        rnd: 0x5A,
        checksum: 0,
        ver: TRANSPORT_VER,
        cmd: cmd.to_byte(),
    };
    let mut buf = hdr.to_bytes().to_vec();
    buf.extend_from_slice(payload);
    let mac_ctx = MacContext::new(mac_key);
    let mac = mac_ctx.mac(&buf);
    buf[1..5].copy_from_slice(&mac.to_le_bytes());
    outer_light_crypt(&mut buf, MacContext::new(mac_key).obf_key());
    buf
}

fn unpack_client_packet(mac_key: &MoonKey, raw: &[u8]) -> (ClientMsgHeader, Vec<u8>) {
    let mut buf = raw.to_vec();
    outer_light_crypt(&mut buf, MacContext::new(mac_key).obf_key());
    let hdr = ClientMsgHeader::from_bytes(&buf).unwrap();
    let saved = [buf[1], buf[2], buf[3], buf[4]];
    buf[1..5].copy_from_slice(&0u32.to_le_bytes());
    let mac = MacContext::new(mac_key).mac(&buf);
    assert_eq!(mac, hdr.checksum);
    buf[1..5].copy_from_slice(&saved);
    (hdr, buf[CLIENT_HDR_SIZE..].to_vec())
}

fn recv_client_packet(server_sock: &UdpSocket, client: &mut Client) -> (ClientMsgHeader, Vec<u8>) {
    let (hdr, payload, _) = recv_client_packet_with_raw_len(server_sock, client);
    (hdr, payload)
}

fn recv_client_packet_with_raw_len(
    server_sock: &UdpSocket,
    client: &mut Client,
) -> (ClientMsgHeader, Vec<u8>, usize) {
    let _events = pump_inline_reader_collect(client);
    let mut ack_buf = [0u8; 2048];
    let (n, _from) = server_sock.recv_from(&mut ack_buf).unwrap();
    let (hdr, payload) = unpack_client_packet(&client.cfg.mac_key, &ack_buf[..n]);
    (hdr, payload, n)
}

fn recv_client_packet_with_events(
    server_sock: &UdpSocket,
    client: &mut Client,
) -> ((ClientMsgHeader, Vec<u8>), Vec<Event>) {
    let events = pump_inline_reader_collect(client);
    let mut ack_buf = [0u8; 2048];
    let (n, _from) = server_sock.recv_from(&mut ack_buf).unwrap();
    (
        unpack_client_packet(&client.cfg.mac_key, &ack_buf[..n]),
        events,
    )
}

fn inline_reader_test_client() -> (UdpSocket, SocketAddr, Client) {
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    let server_addr = server_sock.local_addr().unwrap();

    let client_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    let client_addr = client_sock.local_addr().unwrap();

    let mut client = Client::new(dummy_cfg_for_server(server_addr));
    client.testing_set_domain_ready(true);
    client.transport.socket = Some(client_sock);
    client.start_inline_reader_session();

    (server_sock, client_addr, client)
}

#[test]
fn socket_packet_counters_track_physical_send_and_receive() {
    let (server_sock, client_addr, mut client) = inline_reader_test_client();
    client.transport.current_local_port = Some(client_addr.port());

    client.dispatch_send(
        Command::Ping.to_byte(),
        &[0xAA; 3],
        Some(&[0xBB]),
        server_sock.local_addr().unwrap(),
    );
    assert_eq!(client.transport.current_sent_packets, 2);
    assert_eq!(client.transport.current_sent_bytes, 4);

    server_sock.send_to(&[0xCC; 2], client_addr).unwrap();
    pump_inline_reader(&mut client);
    assert_eq!(client.transport.current_received_packets, 1);
    assert_eq!(client.transport.current_received_bytes, 2);
}

#[test]
fn receive_scratch_is_reused_and_short_packets_do_not_include_old_tail() {
    let (server_sock, client_addr, mut client) = inline_reader_test_client();
    let buffer = client.transport.recv_buf.as_ptr();
    for packet in [&[0xCC; 512][..], &[0xDD; 2][..], &[][..]] {
        server_sock.send_to(packet, client_addr).unwrap();
        pump_inline_reader(&mut client);
        assert_eq!(client.transport.recv_buf.as_ptr(), buffer);
        assert_eq!(client.transport.recv_buf.len(), 65535);
    }
    pump_inline_reader(&mut client); // WouldBlock must also return the same buffer.
    assert_eq!(client.transport.recv_buf.as_ptr(), buffer);
    assert_eq!(client.transport.current_received_packets, 3);
    assert_eq!(client.transport.current_received_bytes, 514);
}

fn pump_inline_reader(client: &mut Client) {
    let _events = pump_inline_reader_collect(client);
}

fn pump_inline_reader_collect(client: &mut Client) -> Vec<Event> {
    let mut dispatcher = EventDispatcher::new();
    let mut mode = RunMode::new(&mut dispatcher);
    ProtocolCore { client }.recv_drain_phase(
        0,
        Instant::now() + Duration::from_millis(30),
        &mut mode,
    );
    drop(mode);
    dispatcher.take_queued_events()
}

fn assert_raw_events(events: &[Event], expected: &[(Command, &[u8])]) {
    assert_eq!(events.len(), expected.len());
    for (event, (expected_cmd, expected_payload)) in events.iter().zip(expected.iter()) {
        assert!(matches!(
            event,
            Event::Raw { cmd, payload }
                if cmd == expected_cmd && payload.as_slice() == *expected_payload
        ));
    }
}

fn assert_no_inline_reader_events(client: &mut Client, why: &str) {
    let deadline = Instant::now() + Duration::from_millis(30);
    while Instant::now() < deadline {
        let events = pump_inline_reader_collect(client);
        assert!(events.is_empty(), "{why}: got {events:?}");
        thread::sleep(Duration::from_millis(1));
    }
}

fn wait_reader_total_recv(client: &mut Client, expected: u64) {
    let deadline = Instant::now() + Duration::from_secs(1);
    while client.total_recv() < expected && Instant::now() < deadline {
        pump_inline_reader(client);
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(client.total_recv(), expected);
}

fn service_ping_payload(
    trip_delay: i32,
    pmtu: u16,
    global_timing_orders: u16,
    overheat: u8,
    rsq: u8,
) -> Vec<u8> {
    let mut payload = vec![0u8; control::PING_SIZE];
    payload[16..20].copy_from_slice(&trip_delay.to_le_bytes());
    payload[20..22].copy_from_slice(&pmtu.to_le_bytes());
    payload[22..24].copy_from_slice(&global_timing_orders.to_le_bytes());
    payload[24] = overheat;
    payload[41] = rsq;
    payload
}

#[test]
fn ping_health_distinguishes_missing_ping_from_zero_rtt() {
    let mut client = Client::new(dummy_cfg_for_server("127.0.0.1:3000".parse().unwrap()));
    assert_eq!(client.kernel_health().core_round_trip_ms, None);
    for (index, rtt) in [0, 123, 0].into_iter().enumerate() {
        let payload = service_ping_payload(rtt, 1200, 0, 0, 255);
        assert!(client.apply_ping_and_build_response(&payload, 45_000.0, 45_000.0, 0, 0).is_some());
        assert_eq!(client.kernel_health().core_round_trip_ms, Some(rtt as u32));
        assert_eq!(client.kernel_health().disk_busy_percent, None);
        assert_eq!(client.kernel_health().disk_used_percent, None);
        assert_eq!(client.ping_count(), index as u32 + 1);
    }
}

#[test]
fn ping_optional_health_reaches_snapshot_and_resets_on_hard_session() {
    let mut client = Client::new(dummy_cfg_for_server("127.0.0.1:3000".parse().unwrap()));
    let other = Client::new(dummy_cfg_for_server("127.0.0.1:3001".parse().unwrap()));
    let mut dispatcher = EventDispatcher::new();
    client.server_token = 1;
    assert_eq!(client.kernel_health().extreme_memory_mode, None);
    assert_eq!(client.kernel_health().disk_busy_percent, None);
    assert_eq!(client.kernel_health().disk_used_percent, None);
    for (flags, busy, used) in [
        (2, None, None), (3, None, None), (1, None, None), (0, None, None),
        (6, Some(0), None), (7, Some(100), None), (4, Some(101), None), (4, Some(255), None),
        (4, Some(37), None), (0, None, None),
        (16, None, Some(0)), (17, None, Some(100)), (16, None, Some(101)), (16, None, Some(255)),
        (20, Some(37), Some(95)), (16, None, Some(95)), (4, Some(37), None),
        (20, Some(255), Some(95)), (20, Some(37), Some(255)), (0, None, None),
        (22, Some(37), Some(95)),
    ] {
        let mut payload = service_ping_payload(0, 1200, 0, 0, 255);
        payload[56] = flags;
        if flags & control::PING_FLAG_MEMORY_INFO != 0 {
            payload.extend_from_slice(&[42, 0, 43, 0, 4]);
        }
        if let Some(value) = busy { payload.push(value); }
        if let Some(value) = used { payload.push(value); }
        let previous = dispatcher.snapshot().kernel_health();
        let response = client.apply_ping_and_build_response(&payload, 45_000.0, 45_000.0, 0, 0).unwrap();
        assert_eq!(response[56] & control::PING_FLAG_EXTREME_MEMORY_MODE, 0);
        assert_eq!(response[56] & control::PING_FLAG_DISK_BUSY, 0);
        assert_eq!(response[56] & control::PING_FLAG_DISK_USED, 0);
        assert_ne!(response[56] & control::PING_FLAG_WANT_DISK_BUSY, 0);
        assert_ne!(response[56] & control::PING_FLAG_WANT_DISK_USED, 0);
        let mut out = Vec::new();
        dispatcher.dispatch_into_active_actions(
            Command::Ping, &payload, 0, &mut out,
            &crate::events::ActiveDispatchContext::from_client(&client), &mut Vec::new(),
        );
        let expected = Some(flags & control::PING_FLAG_EXTREME_MEMORY_MODE != 0);
        assert_eq!(dispatcher.snapshot().kernel_health().extreme_memory_mode, expected);
        assert_eq!(dispatcher.snapshot().kernel_health().disk_busy_percent, busy.filter(|value| *value <= 100));
        assert_eq!(dispatcher.snapshot().kernel_health().disk_used_percent, used.filter(|value| *value <= 100));
        assert_eq!(other.kernel_health().extreme_memory_mode, None);
        assert_eq!(other.kernel_health().disk_busy_percent, None);
        assert_eq!(other.kernel_health().disk_used_percent, None);
        if client.kernel_health() != previous {
            assert!(out.iter().any(|event| matches!(event,
                Event::KernelHealth(health) if *health == client.kernel_health())));
        }
    }
    let retained = dispatcher.snapshot();
    client.need_connect = true;
    ProtocolCore { client: &mut client }.check_hello_send(100);
    assert_eq!(client.kernel_health().extreme_memory_mode, None);
    assert_eq!(client.kernel_health().disk_busy_percent, None);
    assert_eq!(client.kernel_health().disk_used_percent, None);
    let mut out = Vec::new();
    dispatcher.dispatch_into_active_actions(
        Command::WhoAreYou, &[], 100, &mut out,
        &crate::events::ActiveDispatchContext::from_client(&client), &mut Vec::new(),
    );
    assert_eq!(dispatcher.snapshot().kernel_health().extreme_memory_mode, None);
    assert_eq!(dispatcher.snapshot().kernel_health().disk_busy_percent, None);
    assert_eq!(dispatcher.snapshot().kernel_health().disk_used_percent, None);
    assert_eq!(retained.kernel_health().extreme_memory_mode, Some(true));
    assert_eq!(retained.kernel_health().disk_busy_percent, Some(37));
    assert_eq!(retained.kernel_health().disk_used_percent, Some(95));
    assert!(out.iter().any(|event| matches!(event,
        Event::KernelHealth(health) if health.extreme_memory_mode.is_none())));
}

fn encrypted_server_hello(
    master_key: &MoonKey,
    cmd: Command,
    client_id: u64,
    rnd: [u8; 16],
    mix_ts: u64,
    server_token: u64,
    peer_app_token: u64,
) -> Vec<u8> {
    let mut hello = handshake::Hello::new(mix_ts, peer_app_token);
    hello.rnd = rnd;
    hello.server_token = server_token;
    hello.app_token = peer_app_token;
    hello.timestamp = delphi_now();
    let aad = handshake::handshake_aad(client_id, cmd.to_byte());
    crypto::encrypt(master_key, &hello.to_bytes_packed(), &aad)
}

fn encrypted_want_new_hello(client: &Client, mix_ts: u64) -> Vec<u8> {
    let mut hello = handshake::Hello::new(mix_ts, 0);
    hello.rnd = client.handshake_rnd;
    hello.server_token = 0;
    hello.peer_mix = 0;
    hello.app_token = 0;
    hello.timestamp = delphi_now();
    let aad = handshake::handshake_aad(client.cfg.client_id, Command::WantNewHello.to_byte());
    crypto::encrypt(&client.cfg.master_key, &hello.to_bytes_packed(), &aad)
}

fn encrypted_session_server_hello(
    client: &Client,
    cmd: Command,
    mix_ts: u64,
    server_token: u64,
    peer_app_token: u64,
    peer_mix: u64,
) -> Vec<u8> {
    encrypted_session_server_hello_with_rnd(
        client,
        cmd,
        client.handshake_rnd,
        mix_ts,
        server_token,
        peer_app_token,
        peer_mix,
    )
}

fn encrypted_session_server_hello_with_rnd(
    client: &Client,
    cmd: Command,
    rnd: [u8; 16],
    mix_ts: u64,
    server_token: u64,
    peer_app_token: u64,
    peer_mix: u64,
) -> Vec<u8> {
    let mut hello = handshake::Hello::new(mix_ts, peer_app_token);
    hello.rnd = rnd;
    hello.server_token = server_token;
    hello.app_token = peer_app_token;
    hello.peer_mix = peer_mix;
    hello.timestamp = delphi_now();
    let aad = handshake::handshake_aad(client.cfg.client_id, cmd.to_byte());
    let cipher = client
        .recv
        .data_read_state
        .decode_cipher
        .as_ref()
        .expect("test session decode cipher");
    crypto::encrypt_with_cipher(cipher, &hello.to_bytes_packed(), &aad)
}

fn install_active_session(client: &mut Client, server_token: u64) -> (MoonKey, MoonKey) {
    client.session_rnd = client.handshake_rnd;
    let (encode_key, decode_key) = crypto::generate_session_sub_keys(
        &client.cfg.master_key,
        client.cfg.client_id,
        server_token,
        &client.session_rnd,
    );
    client.server_token = server_token;
    client.encode_key = encode_key;
    client.decode_key = decode_key;
    client.encode_cipher = Some(crypto::cipher_from_key(&encode_key));
    client
        .recv
        .data_read_state
        .set_decode_cipher(crypto::cipher_from_key(&decode_key));
    client.authorized = true;
    client.auth_status = AuthStatus::AuthDone;
    client.need_connect = false;
    client.lifecycle.was_ever_connected = true;
    client.refresh_ack_session32();
    (encode_key, decode_key)
}

fn encrypted_server_control(
    client: &Client,
    msg_num: u64,
    cmd: Command,
    payload: &[u8],
) -> Vec<u8> {
    let mut plaintext =
        Vec::with_capacity(crate::protocol::crypted::CRYPTO_HEADER_SIZE + payload.len());
    plaintext.extend_from_slice(&0xCAFEu16.to_le_bytes());
    plaintext.extend_from_slice(&msg_num.to_le_bytes());
    plaintext.push(cmd.to_byte());
    plaintext.push(0);
    plaintext.extend_from_slice(payload);
    let cipher = client
        .recv
        .data_read_state
        .decode_cipher
        .as_ref()
        .expect("test server decode cipher");
    crypto::encrypt_with_cipher(cipher, &plaintext, &[])
}

#[test]
fn service_cmds_include_handshake_and_keepalive() {
    for cmd in [
        Command::Ping,
        Command::WantNewHello,
        Command::WrongHello,
        Command::WhoAreYou,
        Command::Fine,
        Command::NeedHelloAgain,
        Command::SizeTest,
        Command::ProbeMTU,
        Command::SlicedACK,
    ] {
        assert!(is_service_cmd(cmd.to_byte()), "{cmd:?} must be service");
    }
}

#[test]
fn data_channels_are_not_service_cmds() {
    for cmd in [
        Command::Order,
        Command::UI,
        Command::Strat,
        Command::API,
        Command::Balance,
        Command::TradesStream,
        Command::OrderBook,
    ] {
        assert!(!is_service_cmd(cmd.to_byte()), "{cmd:?} must stay data");
    }
}

#[test]
fn sliced_is_not_err_emu_service() {
    assert!(
        !is_service_cmd(Command::Sliced.to_byte()),
        "ErrEmu must drop MPC_Sliced with the full configured rate like Delphi"
    );
}

#[test]
// parity: MoonBot MoonProtoUDPClient.pas:TMoonProtoUDPClient.UDPRead (MoonProtoErrEmu)
fn err_emu_halves_service_drop_rate() {
    assert_eq!(
        err_emu_drop_rate_for_cmd(50, Command::Fine.to_byte()),
        25,
        "Delphi MoonProtoErrEmu halves service/handshake commands"
    );
    assert_eq!(
        err_emu_drop_rate_for_cmd(50, Command::NeedHelloAgain.to_byte()),
        25
    );
    assert_eq!(
        err_emu_drop_rate_for_cmd(50, Command::SlicedACK.to_byte()),
        25
    );
    assert_eq!(
        err_emu_drop_rate_for_cmd(50, Command::Sliced.to_byte()),
        50,
        "MPC_Sliced data must keep the full configured drop rate"
    );
    assert_eq!(err_emu_drop_rate_for_cmd(250, Command::API.to_byte()), 100);
}

#[test]
fn run_drains_udp_data_without_wake_fifo() {
    let _err_emu_guard = err_emu_test_guard();
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut client = Client::new(dummy_cfg_for_server(server_sock.local_addr().unwrap()));
    client.testing_set_domain_ready(true);
    client.authorized = true;
    client.transport.socket = Some(UdpSocket::bind("127.0.0.1:0").unwrap());
    client.need_connect = false;
    client.start_inline_reader_session();
    let client_addr = client
        .transport
        .socket
        .as_ref()
        .unwrap()
        .local_addr()
        .unwrap();
    // Data stands in for "a non-sensitive data command": S1 drops plaintext
    // sensitive cmds (Order/Strat/UI/Balance) at decode, so reader-delivery tests
    // use a non-sensitive command (these go through the same generic path).
    let packet = pack_server_packet(&client.cfg.mac_key, Command::Data, &[0xAA, 0xBB]);
    server_sock.send_to(&packet, client_addr).unwrap();

    let mut dispatcher = EventDispatcher::new();
    let mut mode = RunMode::new(&mut dispatcher);
    let mut core = ProtocolCore {
        client: &mut client,
    };
    let deadline = Instant::now() + Duration::from_millis(30);
    let mut seen = false;
    while Instant::now() < deadline {
        let _ = core.run_step(&mut mode);
        seen = mode.dispatcher.take_queued_events().iter().any(|event| {
            matches!(
                event,
                Event::Raw {
                    cmd: Command::Data,
                    payload
                } if payload == &[0xAA, 0xBB]
            )
        });
        if seen {
            break;
        }
    }
    drop(mode);
    assert!(
        seen,
        "run loop must drain UDP data directly, without a wake FIFO"
    );
}

#[test]
fn reader_sends_sliced_ack_without_main_loop_tick() {
    let _err_emu_guard = err_emu_test_guard();
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    server_sock
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let server_addr = server_sock.local_addr().unwrap();

    let client_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    client_sock
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let client_addr = client_sock.local_addr().unwrap();

    let mut client = Client::new(dummy_cfg_for_server(server_addr));
    client.testing_set_domain_ready(true);
    client.authorized = true;
    client.transport.socket = Some(client_sock);
    client.start_inline_reader_session();

    let slice_payload = vec![
        0x2A,
        0x00, // DatagramNum = 42
        0x00, // BlockNum = 0
        0x00, // MaxBlockNum = 0
        Command::Data.to_byte(),
        0xDE,
        0xAD,
    ];
    let packet = pack_server_packet(&client.cfg.mac_key, Command::Sliced, &slice_payload);
    server_sock.send_to(&packet, client_addr).unwrap();

    let ((hdr, ack_payload), events) = recv_client_packet_with_events(&server_sock, &mut client);

    assert_eq!(hdr.cmd, Command::SlicedACK.to_byte());
    assert_eq!(ack_payload.len(), slicing::ACK256_WIRE_SIZE);
    assert_eq!(ack_payload[0] & 0x01, 0x01);
    assert_eq!(&ack_payload[32..34], &42u16.to_le_bytes());
    assert_raw_events(&events, &[(Command::Data, &[0xDE, 0xAD])]);
    assert_no_inline_reader_events(
        &mut client,
        "single-owner receive drains decoded payload in the same datagram step",
    );
    assert!(
        client.total_sent() > 0,
        "ProtocolCore receive must send ACK immediately before write tick"
    );
}

fn route_progress_slice(client: &mut Client, server: &UdpSocket, mode: &mut RunMode<'_>, packet: &[u8], now: i64) -> Vec<u8> {
    let mut protocol_wait = Duration::ZERO;
    assert!(ProtocolCore { client }.route_command(
        Command::Sliced.to_byte(), packet, packet.len() as u64, 0, now, mode, &mut protocol_wait,
    ));
    let mut raw = [0; 2048];
    let size = server.recv(&mut raw).expect("runtime must send an ACK for each fragment");
    let (header, ack) = unpack_client_packet(&client.cfg.mac_key, &raw[..size]);
    assert_eq!(header.cmd, Command::SlicedACK.to_byte());
    ack
}

#[test]
fn runtime_sliced_progress_preserves_slow_messages_until_dispatch() {
    let _loss = err_emu_test_guard();
    for encrypted in [false, true] {
        for (parts, step_ms, reverse) in [(12, 500, false), (12, 1000, false), (24, 4000, true), (256, 500, false)] {
            let (server, _, mut receiver) = inline_reader_test_client();
            server.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
            receiver.authorized = true;
            let expected: Vec<u8> = (0..parts).map(|i| i as u8).collect();
            let message = if encrypted {
                install_active_session(&mut receiver, 42);
                let mut message = vec![Command::Crypted.to_byte()];
                message.extend_from_slice(&encrypted_server_control(&receiver, 1, Command::Data, &expected));
                message
            } else {
                let mut message = vec![Command::Data.to_byte()];
                message.extend_from_slice(&expected);
                message
            };
            let packets: Vec<_> = (0..parts).map(|i| {
                let mut packet = vec![42, 0, i as u8, (parts - 1) as u8];
                packet.extend_from_slice(&message[i * message.len() / parts..(i + 1) * message.len() / parts]);
                packet
            }).collect();
            let mut sender = Client::new(dummy_cfg_for_server(server.local_addr().unwrap()));
            sender.ack_session32_value = receiver.ack_session32_value;
            sender.sending.push(SentSliced {
                datagram_num: 42, slices: packets.clone(), piece_last_checked: vec![0; parts],
                ack_flags: [0; 32], blocks_count: parts, sent_count: parts, last_checked: 0,
                retry_count: 0, last_retry_inc: 0, max_retry_count: 6, u_key: UniqueKey::none(),
            });
            let mut dispatcher = EventDispatcher::new();
            let mut mode = RunMode::new(&mut dispatcher);
            for i in 0..parts {
                let block = if reverse { parts - i - 1 } else { i };
                let now = 10_000 + i as i64 * step_ms;
                let ack = route_progress_slice(&mut receiver, &server, &mut mode, &packets[block], now);
                sender.on_new_sliced_ack(&ack);
                let mut writer = ProtocolCore { client: &mut sender };
                let mut acks = writer.get_copy_acks();
                writer.apply_copy_acks(&mut acks, now);
                assert_eq!(sender.sending.is_empty(), i + 1 == parts, "sender completion must match received parts");
                if i + 1 < parts { assert!(mode.dispatcher.take_queued_events().is_empty()); }
            }
            let events = mode.dispatcher.take_queued_events();
            println!("sliced parts={parts} step_ms={step_ms} encrypted={encrypted} reverse={reverse}: all_acked={} delivered={}",
                sender.sending.is_empty(), events.len());
            assert_raw_events(&events, &[(Command::Data, &expected)]);
            assert!(receiver.transport.recv_slicer.receiving.is_empty());
            let ack = route_progress_slice(&mut receiver, &server, &mut mode, &packets[0], 10_000 + parts as i64 * step_ms);
            assert!(ack[..32].iter().all(|byte| *byte == 0xFF));
            assert!(mode.dispatcher.take_queued_events().is_empty(), "lost final ACK must not repeat dispatch");
        }
    }
}

#[test]
fn runtime_unrelated_traffic_expires_idle_assembly_without_false_full_ack() {
    let _loss = err_emu_test_guard();
    let (server, _, mut client) = inline_reader_test_client();
    server.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    client.authorized = true;
    let mut dispatcher = EventDispatcher::new();
    let mut mode = RunMode::new(&mut dispatcher);
    let first = [42, 0, 0, 1, Command::Data.to_byte(), 0xAA];
    route_progress_slice(&mut client, &server, &mut mode, &first, 1000);
    let mut protocol_wait = Duration::ZERO;
    ProtocolCore { client: &mut client }.route_command(
        Command::Data.to_byte(), vec![0xCC], 1, 0, 61_001, &mut mode, &mut protocol_wait,
    );
    assert!(client.transport.recv_slicer.receiving.is_empty());
    assert_raw_events(&mode.dispatcher.take_queued_events(), &[(Command::Data, &[0xCC])]);
    let ack = route_progress_slice(&mut client, &server, &mut mode, &[42, 0, 1, 1, 0xBB], 61_002);
    assert_eq!(ack[0], 2);
    assert!(ack[1..32].iter().all(|byte| *byte == 0));
    assert!(mode.dispatcher.take_queued_events().is_empty());
    route_progress_slice(&mut client, &server, &mut mode, &first, 61_003);
    assert_raw_events(&mode.dispatcher.take_queued_events(), &[(Command::Data, &[0xAA, 0xBB])]);
}

#[test]
fn reader_handles_sliced_ack_without_recv_event_backlog() {
    let _err_emu_guard = err_emu_test_guard();
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    let server_addr = server_sock.local_addr().unwrap();

    let client_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    client_sock
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let client_addr = client_sock.local_addr().unwrap();

    let mut client = Client::new(dummy_cfg_for_server(server_addr));
    client.testing_set_domain_ready(true);
    client.authorized = true;
    client.transport.socket = Some(client_sock);
    client.start_inline_reader_session();

    let datagram_num = 0x3344u16;
    let mut ack_payload = vec![0u8; slicing::ACK256_WIRE_SIZE];
    ack_payload[0] = 0b1010_0101;
    ack_payload[32..34].copy_from_slice(&datagram_num.to_le_bytes());
    let packet = pack_server_packet(&client.cfg.mac_key, Command::SlicedACK, &ack_payload);
    server_sock.send_to(&packet, client_addr).unwrap();

    wait_reader_total_recv(&mut client, packet.len() as u64);
    let deadline = Instant::now() + Duration::from_secs(1);
    while client.send_lock.lock().incoming_sliced_acks.is_empty() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    let ack = client.send_lock.lock().incoming_sliced_acks.pop().unwrap();
    assert_no_inline_reader_events(
        &mut client,
        "Delphi OnNewSlicedACK only queues ACK; no DataReadInt/no reader event",
    );

    assert_eq!(ack.datagram_num, datagram_num);
    assert_eq!(ack.flags[0], 0b1010_0101);
    assert_eq!(client.metrics.total_recv, packet.len() as u64);
}

#[test]
fn reader_handles_partial_sliced_without_recv_event_backlog() {
    let _err_emu_guard = err_emu_test_guard();
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    server_sock
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let server_addr = server_sock.local_addr().unwrap();

    let client_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    client_sock
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let client_addr = client_sock.local_addr().unwrap();

    let mut client = Client::new(dummy_cfg_for_server(server_addr));
    client.testing_set_domain_ready(true);
    client.authorized = true;
    client.transport.socket = Some(client_sock);
    client.start_inline_reader_session();

    let datagram_num = 43u16;
    let slice_payload = vec![
        datagram_num as u8,
        (datagram_num >> 8) as u8,
        0x00, // BlockNum = 0
        0x01, // MaxBlockNum = 1, so this packet is only a partial datagram
        Command::Data.to_byte(),
        0xCA,
        0xFE,
    ];
    let packet = pack_server_packet(&client.cfg.mac_key, Command::Sliced, &slice_payload);
    server_sock.send_to(&packet, client_addr).unwrap();

    let ((hdr, ack_payload), first_events) =
        recv_client_packet_with_events(&server_sock, &mut client);
    wait_reader_total_recv(&mut client, packet.len() as u64);
    assert!(first_events.is_empty());
    assert_no_inline_reader_events(
        &mut client,
        "partial Sliced must only ACK and stay in Receiving; no DataReadInt before completion",
    );

    assert_eq!(hdr.cmd, Command::SlicedACK.to_byte());
    assert_eq!(ack_payload.len(), slicing::ACK256_WIRE_SIZE);
    assert_eq!(ack_payload[0] & 0x01, 0x01);
    assert_eq!(&ack_payload[32..34], &datagram_num.to_le_bytes());

    let slice_payload_2 = vec![
        datagram_num as u8,
        (datagram_num >> 8) as u8,
        0x01, // BlockNum = 1
        0x01, // MaxBlockNum = 1
        0xBE,
        0xEF,
    ];
    let packet2 = pack_server_packet(&client.cfg.mac_key, Command::Sliced, &slice_payload_2);
    server_sock.send_to(&packet2, client_addr).unwrap();
    let ((hdr2, ack_payload2), second_events) =
        recv_client_packet_with_events(&server_sock, &mut client);

    assert_eq!(hdr2.cmd, Command::SlicedACK.to_byte());
    assert_eq!(ack_payload2[0] & 0x03, 0x03);
    assert_eq!(&ack_payload2[32..34], &datagram_num.to_le_bytes());
    assert_raw_events(
        &second_events,
        &[(Command::Data, &[0xCA, 0xFE, 0xBE, 0xEF])],
    );
    assert_eq!(
        client.metrics.total_recv,
        (packet.len() + packet2.len()) as u64
    );
}

#[test]
fn reader_handles_size_test_without_main_loop_tick() {
    let _err_emu_guard = err_emu_test_guard();
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    server_sock
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let server_addr = server_sock.local_addr().unwrap();

    let client_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    client_sock
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let client_addr = client_sock.local_addr().unwrap();

    let mut client = Client::new(dummy_cfg_for_server(server_addr));
    client.transport.socket = Some(client_sock);
    client.start_inline_reader_session();

    let size = 64u16;
    let packet_num = 9u16;
    let series = 0xBEEFu16;
    let mut size_test = Vec::new();
    size_test.extend_from_slice(&size.to_le_bytes());
    size_test.extend_from_slice(&packet_num.to_le_bytes());
    size_test.extend_from_slice(&series.to_le_bytes());
    let packet = pack_server_packet(&client.cfg.mac_key, Command::SizeTest, &size_test);
    server_sock.send_to(&packet, client_addr).unwrap();

    let (hdr, ack_payload, ack_wire_len) =
        recv_client_packet_with_raw_len(&server_sock, &mut client);
    wait_reader_total_recv(&mut client, packet.len() as u64);
    assert_no_inline_reader_events(
        &mut client,
        "SizeTest sends SizeAck immediately and does not enqueue DataReadInt",
    );

    assert_eq!(hdr.cmd, Command::SizeAck.to_byte());
    assert_eq!(ack_wire_len, size as usize);
    assert_eq!(ack_payload.len(), size as usize - CLIENT_HDR_SIZE);
    assert_eq!(&ack_payload[0..2], &size.to_le_bytes());
    assert_eq!(&ack_payload[4..6], &series.to_le_bytes());
    assert_eq!(client.recv.data_read_state.data_size_ack_series_num, series);
    assert_eq!(client.metrics.total_recv, packet.len() as u64);
}

#[test]
fn reader_handles_probe_mtu_without_main_loop_tick() {
    let _err_emu_guard = err_emu_test_guard();
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    server_sock
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let server_addr = server_sock.local_addr().unwrap();

    let client_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    client_sock
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let client_addr = client_sock.local_addr().unwrap();

    let mut client = Client::new(dummy_cfg_for_server(server_addr));
    client.transport.socket = Some(client_sock);
    client.start_inline_reader_session();

    let probe_id = 0x1234u16;
    let probe_index = 1u8;
    let test_size = 80u16;
    let mut probe = Vec::new();
    probe.extend_from_slice(&probe_id.to_le_bytes());
    probe.push(probe_index);
    probe.extend_from_slice(&test_size.to_le_bytes());
    let packet = pack_server_packet(&client.cfg.mac_key, Command::ProbeMTU, &probe);
    server_sock.send_to(&packet, client_addr).unwrap();

    let (hdr, ack_payload, ack_wire_len) =
        recv_client_packet_with_raw_len(&server_sock, &mut client);
    wait_reader_total_recv(&mut client, packet.len() as u64);
    assert_no_inline_reader_events(
        &mut client,
        "ProbeMTU sends ProbeMTUAck immediately and does not enqueue DataReadInt",
    );

    assert_eq!(hdr.cmd, Command::ProbeMTUAck.to_byte());
    assert_eq!(ack_wire_len, test_size as usize);
    assert_eq!(ack_payload.len(), test_size as usize - CLIENT_HDR_SIZE);
    assert_eq!(&ack_payload[0..2], &probe_id.to_le_bytes());
    assert_eq!(ack_payload[2], probe_index);
    assert_eq!(&ack_payload[3..5], &test_size.to_le_bytes());
    assert_eq!(client.metrics.total_recv, packet.len() as u64);
}

#[test]
fn reader_handles_ping_response_without_main_loop_tick() {
    let _err_emu_guard = err_emu_test_guard();
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    server_sock
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let server_addr = server_sock.local_addr().unwrap();

    let client_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    client_sock
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let client_addr = client_sock.local_addr().unwrap();

    let mut client = Client::new(dummy_cfg_for_server(server_addr));
    client.testing_set_domain_ready(true);
    client.metrics.total_sent.store(777, Ordering::Relaxed);
    client.auth_status = AuthStatus::AuthDone;
    client.authorized = true;
    client.need_connect = true;
    client.transport.socket = Some(client_sock);
    client.start_inline_reader_session();

    let mut ping = service_ping_payload(123, 8_224, 456, 7, 128);
    ping[56] = control::PING_FLAG_DISK_BUSY | control::PING_FLAG_DISK_USED;
    ping.extend_from_slice(&[37, 95]);
    let packet = pack_server_packet(&client.cfg.mac_key, Command::Ping, &ping);
    server_sock.send_to(&packet, client_addr).unwrap();

    let ((hdr, response), events) = recv_client_packet_with_events(&server_sock, &mut client);

    assert_eq!(hdr.cmd, Command::Ping.to_byte());
    assert_eq!(
        response.len(),
        control::PING_SIZE + control::PING_MEMORY_INFO_SIZE,
        "the first Ping response carries the periodic memory/core profile"
    );
    assert_eq!(
        response[56],
        control::PING_FLAG_MEMORY_INFO | control::PING_FLAG_WANT_DISK_BUSY | control::PING_FLAG_WANT_DISK_USED,
    );
    assert_ne!(response[61], 0, "logical CPU count must be reported");
    assert_eq!(
        u64::from_le_bytes(response[25..33].try_into().unwrap()),
        777
    );
    assert_eq!(
        u64::from_le_bytes(response[33..41].try_into().unwrap()),
        packet.len() as u64,
        "Delphi SendPing writes TotalRecvBytes after UDPRead counted the current packet"
    );
    assert_eq!(
        u64::from_le_bytes(response[42..50].try_into().unwrap()),
        2048,
        "empty MPSlider BuildAckHalf still writes the tail-half AckStart"
    );
    assert_eq!(
        u32::from_le_bytes(response[50..54].try_into().unwrap()),
        client.ack_session32_value,
    );
    assert!(matches!(
        &events[..],
        [Event::KernelHealth(health), Event::Raw { cmd, payload }]
            if *health == client.kernel_health()
                && *cmd == Command::Ping
                && payload == &ping
    ));
    assert_no_inline_reader_events(
        &mut client,
        "single-owner receive applies Ping update and drains callback in the same datagram step",
    );
    assert_eq!(client.round_trip_delay, 123);
    assert_eq!(client.actual_pmtu, 8_224);
    assert_eq!(
        client.kernel_health(),
        crate::state::KernelHealth {
            extreme_memory_mode: Some(false),
            process_cpu_percent: 0,
            system_cpu_percent: 0,
            disk_busy_percent: Some(37),
            disk_used_percent: Some(95),
            used_memory_mb: None,
            free_physical_memory_mb: None,
            logical_cpu_count: None,
            core_round_trip_ms: Some(123),
            order_api_latency_ms: Some(456),
        }
    );
    assert_eq!(client.ping_count, 1);
    assert_eq!(client.metrics.total_recv, packet.len() as u64);
    assert_eq!(client.auth_status, AuthStatus::AuthDone);
    assert!(!client.need_connect);

    assert_eq!(client.round_trip_delay_ms(), 123);
    assert_eq!(client.actual_pmtu(), 8_224);
    assert_eq!(client.ping_count(), 1);
    assert_eq!(client.total_recv(), packet.len() as u64);
    assert!(!client.need_connect);
}

#[test]
fn reader_handles_who_are_you_imfriend_without_main_loop_tick() {
    let _err_emu_guard = err_emu_test_guard();
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    server_sock
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let server_addr = server_sock.local_addr().unwrap();

    let client_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    client_sock
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let client_addr = client_sock.local_addr().unwrap();

    let mut client = Client::new(dummy_cfg_for_server(server_addr));
    let token_before = client.client_token;
    let app_token = client.app_token;
    let server_token = 0x2222_3333_4444_5555;
    let peer_app_token = 0xAAAA_BBBB_CCCC_DDDD;
    client.transport.socket = Some(client_sock);
    client.start_inline_reader_session();
    client.start_hello_wait(HelloWaitState::PrimaryHelloCold, 0);
    client.handshake_rnd = [0x31; 16];

    let who = encrypted_server_hello(
        &client.cfg.master_key,
        Command::WhoAreYou,
        client.cfg.client_id,
        client.handshake_rnd,
        client.client_token.wrapping_add(1),
        server_token,
        peer_app_token,
    );
    let packet = pack_server_packet(&client.cfg.mac_key, Command::WhoAreYou, &who);
    server_sock.send_to(&packet, client_addr).unwrap();

    let started = Instant::now();
    let ((hdr1, imfriend1), events1) = recv_client_packet_with_events(&server_sock, &mut client);
    let elapsed = started.elapsed();
    let (hdr2, imfriend2) = recv_client_packet(&server_sock, &mut client);

    assert_eq!(hdr1.cmd, Command::ImFriend.to_byte());
    assert_eq!(hdr2.cmd, Command::ImFriend.to_byte());
    assert!(events1.is_empty());
    assert_eq!(
        imfriend1, imfriend2,
        "Rust keeps Delphi duplicate ImFriend wire effect"
    );
    assert!(
        elapsed >= Duration::from_millis(25),
        "WhoAreYou handler must preserve Delphi's 32ms ImFriend barrier; elapsed={elapsed:?}"
    );
    let (encode_key, decode_key) = crypto::generate_session_sub_keys(
        &client.cfg.master_key,
        client.cfg.client_id,
        server_token,
        &client.handshake_rnd,
    );
    let aad = handshake::handshake_aad(client.cfg.client_id, Command::ImFriend.to_byte());
    let decrypted = crypto::decrypt(&encode_key, &imfriend1, &aad)
        .expect("ImFriend decrypts with client encode key");
    let im = handshake::Hello::from_bytes(&decrypted).expect("valid ImFriend Hello");
    assert_eq!(im.rnd, [0x31; 16]);
    assert_eq!(im.mix_ts, token_before.wrapping_add(2));
    assert_eq!(im.app_token, app_token);

    assert_eq!(client.server_token, server_token);
    assert_eq!(client.peer_app_token, peer_app_token);
    assert_eq!(client.client_token, token_before.wrapping_add(2));
    assert_eq!(client.encode_key, encode_key);
    assert_eq!(client.decode_key, decode_key);
    assert_eq!(client.client_token, token_before.wrapping_add(2));
    assert_eq!(client.encode_key, encode_key);
    assert_eq!(client.decode_key, decode_key);
}

#[test]
fn reader_who_are_you_uses_writer_updated_hello_token() {
    let _err_emu_guard = err_emu_test_guard();
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    server_sock
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let server_addr = server_sock.local_addr().unwrap();

    let client_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    client_sock
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let client_addr = client_sock.local_addr().unwrap();

    let mut client = Client::new(dummy_cfg_for_server(server_addr));
    let token_before = client.client_token;
    let server_token = 0x2222_3333_4444_5555;
    let peer_app_token = 0xAAAA_BBBB_CCCC_DDDD;
    client.transport.socket = Some(client_sock);
    client.start_inline_reader_session();

    ProtocolCore {
        client: &mut client,
    }
    .check_hello_send(100);

    let (hello_hdr, hello_payload) = recv_client_packet(&server_sock, &mut client);
    assert_eq!(hello_hdr.cmd, Command::Hello.to_byte());
    let aad = handshake::handshake_aad(client.cfg.client_id, Command::Hello.to_byte());
    let hello = crypto::decrypt(&client.cfg.master_key, &hello_payload, &aad)
        .and_then(|payload| handshake::Hello::from_bytes(&payload))
        .expect("sent Hello decrypts with master key");
    assert_eq!(hello.mix_ts, token_before.wrapping_add(1));

    let who = encrypted_server_hello(
        &client.cfg.master_key,
        Command::WhoAreYou,
        client.cfg.client_id,
        hello.rnd,
        client.client_token.wrapping_add(1),
        server_token,
        peer_app_token,
    );
    let packet = pack_server_packet(&client.cfg.mac_key, Command::WhoAreYou, &who);
    server_sock.send_to(&packet, client_addr).unwrap();

    let ((hdr1, imfriend1), events1) = recv_client_packet_with_events(&server_sock, &mut client);
    let (hdr2, _imfriend2) = recv_client_packet(&server_sock, &mut client);

    assert_eq!(hdr1.cmd, Command::ImFriend.to_byte());
    assert_eq!(hdr2.cmd, Command::ImFriend.to_byte());
    assert!(events1.is_empty());
    let (encode_key, _decode_key) = crypto::generate_session_sub_keys(
        &client.cfg.master_key,
        client.cfg.client_id,
        server_token,
        &hello.rnd,
    );
    let imfriend_aad = handshake::handshake_aad(client.cfg.client_id, Command::ImFriend.to_byte());
    let im = crypto::decrypt(&encode_key, &imfriend1, &imfriend_aad)
        .and_then(|payload| handshake::Hello::from_bytes(&payload))
        .expect("ImFriend decrypts with client encode key");
    assert_eq!(
        im.mix_ts,
        token_before.wrapping_add(3),
        "Delphi accepts server MixTS, then increments ClientToken for ImFriend",
    );
    assert_eq!(client.client_token, token_before.wrapping_add(3));
}

#[test]
fn reader_drops_who_are_you_when_rnd_is_not_current_handshake() {
    let _err_emu_guard = err_emu_test_guard();
    let (server_sock, client_addr, mut client) = inline_reader_test_client();
    server_sock
        .set_read_timeout(Some(Duration::from_millis(30)))
        .unwrap();
    let token_before = client.client_token;
    client.start_hello_wait(HelloWaitState::PrimaryHelloCold, 0);
    client.handshake_rnd = [0x52; 16];

    let who = encrypted_server_hello(
        &client.cfg.master_key,
        Command::WhoAreYou,
        client.cfg.client_id,
        [0x53; 16],
        client.client_token.wrapping_add(1),
        0x2222_3333_4444_5555,
        0xAAAA_BBBB_CCCC_DDDD,
    );
    let packet = pack_server_packet(&client.cfg.mac_key, Command::WhoAreYou, &who);
    server_sock.send_to(&packet, client_addr).unwrap();

    pump_inline_reader(&mut client);

    assert_eq!(client.server_token, 0);
    assert_eq!(client.peer_app_token, 0);
    assert_eq!(
        client.client_token, token_before,
        "stale/foreign WhoAreYou must not build ImFriend or advance ClientToken",
    );

    let mut raw = [0u8; 256];
    let err = server_sock
        .recv_from(&mut raw)
        .expect_err("stale/foreign WhoAreYou must not produce ImFriend");
    assert!(
        matches!(
            err.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
        ),
        "unexpected recv error: {err}"
    );
}

#[test]
fn reader_handles_fine_auth_done_without_recv_event_backlog() {
    let _err_emu_guard = err_emu_test_guard();
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    let server_addr = server_sock.local_addr().unwrap();

    let client_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    client_sock
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let client_addr = client_sock.local_addr().unwrap();

    let mut client = Client::new(dummy_cfg_for_server(server_addr));
    client.need_connect = true;
    client.start_hello_wait(HelloWaitState::PrimaryImFriendSent, 0);
    client.handshake_rnd = [0x64; 16];
    let server_token = 0x2222;
    let (_encode_key, _decode_key) = install_active_session(&mut client, server_token);
    client.authorized = false;
    client.auth_status = AuthStatus::Connected;
    client.need_connect = true;
    client.transport.socket = Some(client_sock);
    client.start_inline_reader_session();

    let fine = encrypted_session_server_hello(
        &client,
        Command::Fine,
        client.client_token.wrapping_add(1),
        server_token,
        0x3333,
        0,
    );
    let packet = pack_server_packet(&client.cfg.mac_key, Command::Fine, &fine);
    server_sock.send_to(&packet, client_addr).unwrap();

    pump_inline_reader(&mut client);

    assert!(client.authorized);
    assert_eq!(client.auth_status, AuthStatus::AuthDone);
    assert!(!client.need_connect);
    assert!(!client.waiting_hello);
}

#[test]
fn reader_drops_fine_when_rnd_is_not_current_handshake() {
    let _err_emu_guard = err_emu_test_guard();
    let (server_sock, client_addr, mut client) = inline_reader_test_client();
    client.need_connect = true;
    client.start_hello_wait(HelloWaitState::PrimaryImFriendSent, 0);
    client.handshake_rnd = [0x71; 16];
    let server_token = 0x2222;
    install_active_session(&mut client, server_token);
    client.authorized = false;
    client.auth_status = AuthStatus::Connected;
    client.need_connect = true;

    let stale_fine = encrypted_session_server_hello_with_rnd(
        &client,
        Command::Fine,
        [0x72; 16],
        client.client_token.wrapping_add(1),
        server_token,
        0x3333,
        0,
    );
    let packet = pack_server_packet(&client.cfg.mac_key, Command::Fine, &stale_fine);
    server_sock.send_to(&packet, client_addr).unwrap();

    pump_inline_reader(&mut client);

    assert!(!client.authorized);
    assert!(client.need_connect);
    assert!(
        client.waiting_hello,
        "stale Fine must not clear the current Fine wait window",
    );
}

#[test]
fn reader_accepts_rebind_fine_from_current_retry_window() {
    let _err_emu_guard = err_emu_test_guard();
    let (server_sock, client_addr, mut client) = inline_reader_test_client();
    client.need_connect = true;
    client.set_hello_wait_state(HelloWaitState::RebindHelloAgain);
    client.handshake_rnd = [0x81; 16];
    let server_token = 0xAAAA;
    install_active_session(&mut client, server_token);
    client.authorized = false;
    client.auth_status = AuthStatus::Connected;

    let fine = encrypted_session_server_hello(
        &client,
        Command::Fine,
        client.client_token.wrapping_add(1),
        server_token,
        0xBBBB,
        0,
    );
    let packet = pack_server_packet(&client.cfg.mac_key, Command::Fine, &fine);
    server_sock.send_to(&packet, client_addr).unwrap();

    pump_inline_reader(&mut client);

    assert!(client.authorized);
    assert_eq!(client.auth_status, AuthStatus::AuthDone);
    assert!(!client.need_connect);
    assert!(!client.waiting_hello);
}

#[test]
fn reader_keeps_primary_wait_after_invalid_who_are_you() {
    let _err_emu_guard = err_emu_test_guard();
    let (server_sock, client_addr, mut client) = inline_reader_test_client();
    client.start_hello_wait(HelloWaitState::PrimaryHelloCold, 0);
    client.server_token = 0x1234;

    let packet = pack_server_packet(&client.cfg.mac_key, Command::WhoAreYou, b"bad");
    server_sock.send_to(&packet, client_addr).unwrap();

    pump_inline_reader(&mut client);

    assert!(client.waiting_hello);
    assert_eq!(
        client.server_token, 0x1234,
        "invalid handshake payload must not apply WhoAreYou fields",
    );
}

#[test]
fn reader_drops_late_who_are_you_after_server_token_is_set() {
    let _err_emu_guard = err_emu_test_guard();
    let (server_sock, client_addr, mut client) = inline_reader_test_client();
    let token_before = client.client_token;
    client.start_hello_wait(HelloWaitState::PrimaryImFriendSent, 0);
    client.server_token = 0x1111;
    client.peer_app_token = 0x2222;
    client.handshake_rnd = [0x91; 16];

    let who = encrypted_server_hello(
        &client.cfg.master_key,
        Command::WhoAreYou,
        client.cfg.client_id,
        client.handshake_rnd,
        client.client_token.wrapping_add(1),
        0xAAAA,
        0xBBBB,
    );
    let packet = pack_server_packet(&client.cfg.mac_key, Command::WhoAreYou, &who);
    server_sock.send_to(&packet, client_addr).unwrap();

    pump_inline_reader(&mut client);

    assert!(client.waiting_hello);
    assert_eq!(client.server_token, 0x1111);
    assert_eq!(client.peer_app_token, 0x2222);
    assert_eq!(
        client.client_token, token_before,
        "late WhoAreYou after first ServerToken must not build another ImFriend",
    );
}

#[test]
fn reader_clears_fine_wait_after_invalid_fine() {
    let _err_emu_guard = err_emu_test_guard();
    let (server_sock, client_addr, mut client) = inline_reader_test_client();
    client.start_hello_wait(HelloWaitState::PrimaryImFriendSent, 0);
    client.need_connect = true;
    client.server_token = 0x2222;

    let packet = pack_server_packet(&client.cfg.mac_key, Command::Fine, b"bad");
    server_sock.send_to(&packet, client_addr).unwrap();

    pump_inline_reader(&mut client);

    assert!(
        client.waiting_hello,
        "invalid Fine must not clear a still-valid Fine wait window",
    );
    assert!(client.need_connect);
    assert!(!client.authorized);
    assert_ne!(client.auth_status, AuthStatus::AuthDone);
}

#[test]
fn reader_drops_wrong_hello_outside_primary_wait() {
    let _err_emu_guard = err_emu_test_guard();
    let (server_sock, client_addr, mut client) = inline_reader_test_client();
    client.auth_status = AuthStatus::Offline;

    let packet = pack_server_packet(&client.cfg.mac_key, Command::WrongHello, &[]);
    server_sock.send_to(&packet, client_addr).unwrap();

    pump_inline_reader(&mut client);

    assert_eq!(client.auth_status, AuthStatus::Offline);
    assert!(!client.waiting_hello);
}

#[test]
fn reader_handles_want_new_hello_without_recv_event_backlog() {
    let _err_emu_guard = err_emu_test_guard();
    let (server_sock, client_addr, mut client) = inline_reader_test_client();
    client.handshake_rnd = [0x91; 16];
    client.authorized = true;
    client.auth_status = AuthStatus::Offline;
    client.need_connect = false;
    client.soft_reconnect = true;
    client.set_hello_wait_state(HelloWaitState::RebindHelloAgain);
    client.last_sent_hello = 12345;
    client.crypt_msg_counter.store(77, Ordering::Relaxed);
    client.metrics.total_sent.store(123, Ordering::Relaxed);
    client.recv.recvd_slider.has_new_data = true;

    let want = encrypted_want_new_hello(&client, client.client_token.wrapping_add(1));
    let packet = pack_server_packet(&client.cfg.mac_key, Command::WantNewHello, &want);
    server_sock.send_to(&packet, client_addr).unwrap();

    pump_inline_reader(&mut client);

    assert_eq!(client.last_sent_hello, NEVER_SENT_MS);
    assert_eq!(client.auth_status, AuthStatus::Connected);
    assert!(!client.authorized);
    assert!(client.need_connect);
    assert!(!client.soft_reconnect);
    assert_eq!(client.crypt_msg_counter.load(Ordering::Relaxed), 2047);
    assert_eq!(client.total_sent(), 0);
    assert!(!client.recv.recvd_slider.has_new_data);
    assert_eq!(client.last_sent_hello, NEVER_SENT_MS);
    assert_eq!(client.auth_status, AuthStatus::Connected);
    assert!(!client.authorized);
    assert!(client.need_connect);
    assert!(!client.soft_reconnect);
}

#[test]
fn reader_drops_header_only_want_new_hello_before_recv_side_effects() {
    let _err_emu_guard = err_emu_test_guard();
    let (server_sock, client_addr, mut client) = inline_reader_test_client();
    client.handshake_rnd = [0xA2; 16];
    client.set_hello_wait_state(HelloWaitState::RebindHelloAgain);
    client.last_online = 777;
    client.metrics.total_recv = 33;
    let total_recv_shared_before = client.metrics.total_recv_shared.load(Ordering::Relaxed);

    let packet = pack_server_packet(&client.cfg.mac_key, Command::WantNewHello, &[]);
    server_sock.send_to(&packet, client_addr).unwrap();

    pump_inline_reader(&mut client);

    assert_eq!(client.last_online, 777);
    assert_eq!(client.metrics.total_recv, 33);
    assert_eq!(
        client.metrics.total_recv_shared.load(Ordering::Relaxed),
        total_recv_shared_before,
    );
    assert!(client.waiting_hello);
    assert!(!client.next_primary_hello_new_session);
}

#[test]
fn reader_handles_need_hello_again_without_recv_event_backlog() {
    let _err_emu_guard = err_emu_test_guard();
    let (server_sock, client_addr, mut client) = inline_reader_test_client();
    install_active_session(&mut client, 1);
    client.authorized = true;
    client.auth_status = AuthStatus::AuthDone;
    client.last_sent_hello = 12345;
    client.last_need_hello_again = -10_000;

    let need = encrypted_server_control(&client, 1, Command::NeedHelloAgain, &[]);
    let packet = pack_server_packet(&client.cfg.mac_key, Command::Crypted, &need);
    server_sock.send_to(&packet, client_addr).unwrap();

    pump_inline_reader(&mut client);

    assert!(!client.waiting_hello);
    assert!(client.need_connect);
    assert!(client.soft_reconnect);
    assert_eq!(client.last_sent_hello, NEVER_SENT_MS);
}

#[test]
fn nat_binding_change_rebinds_with_hello_again_from_new_socket() {
    let _err_emu_guard = err_emu_test_guard();
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    server_sock
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let server_addr = server_sock.local_addr().unwrap();

    let old_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let old_addr = old_socket.local_addr().unwrap();
    let mut client = Client::new(dummy_cfg_for_server(server_addr));
    let server_token = 0x2222_3333_4444_5555;
    let (_encode_key, _decode_key) = install_active_session(&mut client, server_token);
    client.transport.socket = Some(old_socket);
    client.start_inline_reader_session();

    client.clear_recv_poller();
    let new_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let new_addr = new_socket.local_addr().unwrap();
    assert_ne!(
        old_addr, new_addr,
        "test must emulate a changed NAT binding"
    );
    client.transport.socket = Some(new_socket);
    client.start_inline_reader_session();

    client.authorized = true;
    client.auth_status = AuthStatus::AuthDone;
    client.last_need_hello_again = -10_000;
    let need_payload = encrypted_server_control(&client, 1, Command::NeedHelloAgain, &[]);
    let need = pack_server_packet(&client.cfg.mac_key, Command::Crypted, &need_payload);
    server_sock.send_to(&need, new_addr).unwrap();
    pump_inline_reader(&mut client);

    assert!(!client.waiting_hello);
    assert!(client.need_connect);
    assert!(client.soft_reconnect);
    assert_eq!(client.last_sent_hello, NEVER_SENT_MS);

    ProtocolCore {
        client: &mut client,
    }
    .check_hello_send(100);

    assert!(client.waiting_hello);
    assert!(client.hello_wait_state.allows_hello_again_retry());

    let mut raw = [0u8; 2048];
    let (n, from) = server_sock.recv_from(&mut raw).unwrap();
    assert_eq!(from, new_addr);
    let (hdr, payload) = unpack_client_packet(&client.cfg.mac_key, &raw[..n]);
    assert_eq!(hdr.cmd, Command::HelloAgain.to_byte());
    let aad = handshake::handshake_aad(client.cfg.client_id, Command::HelloAgain.to_byte());
    let hello_again = crypto::decrypt(&client.cfg.master_key, &payload, &aad)
        .and_then(|bytes| handshake::Hello::from_bytes(&bytes))
        .expect("HelloAgain decrypts with master key");
    assert_eq!(
        hello_again.peer_mix,
        crypto::calculate_hello_again_peer_mix(
            &hello_again.rnd,
            hello_again.mix_ts,
            server_token,
            &client.session_rnd,
        ),
    );

    let fine = encrypted_session_server_hello(
        &client,
        Command::Fine,
        client.client_token.wrapping_add(1),
        server_token,
        0xAAAA_BBBB_CCCC_DDDD,
        0,
    );
    let fine_packet = pack_server_packet(&client.cfg.mac_key, Command::Fine, &fine);
    server_sock.send_to(&fine_packet, new_addr).unwrap();
    pump_inline_reader(&mut client);

    assert!(client.authorized);
    assert_eq!(client.auth_status, AuthStatus::AuthDone);
    assert!(!client.waiting_hello);
    assert!(!client.need_connect);
}

#[test]
fn reader_need_hello_again_plaintext_without_session_is_dropped() {
    let _err_emu_guard = err_emu_test_guard();
    let (server_sock, client_addr, mut client) = inline_reader_test_client();
    client.last_sent_hello = 12345;

    let packet = pack_server_packet(&client.cfg.mac_key, Command::NeedHelloAgain, &[]);
    server_sock.send_to(&packet, client_addr).unwrap();

    pump_inline_reader(&mut client);

    assert!(!client.waiting_hello);
    assert!(client.need_connect);
    assert!(!client.soft_reconnect);
    assert_eq!(
        client.last_sent_hello, 12345,
        "plaintext NeedHelloAgain is sensitive session-control and must be ignored"
    );
    assert!(!client.next_primary_hello_new_session);
}

#[test]
fn data_read_decodes_regular_data_without_recv_event_backlog() {
    let _err_emu_guard = err_emu_test_guard();
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    let server_addr = server_sock.local_addr().unwrap();

    let client_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    client_sock
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let client_addr = client_sock.local_addr().unwrap();

    let mut client = Client::new(dummy_cfg_for_server(server_addr));
    client.testing_set_domain_ready(true);
    client.authorized = true;
    client.transport.socket = Some(client_sock);
    client.start_inline_reader_session();

    // Data stands in for "a non-sensitive data command": S1 drops plaintext
    // sensitive cmds (Order/Strat/UI/Balance) at decode, so reader-delivery tests
    // use a non-sensitive command (these go through the same generic path).
    let packet = pack_server_packet(&client.cfg.mac_key, Command::Data, &[0xAA, 0xBB]);
    server_sock.send_to(&packet, client_addr).unwrap();

    let events = pump_inline_reader_collect(&mut client);
    assert_eq!(events.len(), 1);
    assert!(matches!(
        &events[0],
        Event::Raw {
            cmd: Command::Data,
            payload
        } if payload == &[0xAA, 0xBB]
    ));
    assert_no_inline_reader_events(
        &mut client,
        "regular data must be delivered immediately, not left in decoded queue",
    );
    assert_eq!(client.metrics.total_recv, packet.len() as u64);
}

#[test]
fn reader_err_emu_drop_updates_stats_without_recv_event_backlog() {
    let _err_emu_guard = err_emu_test_guard();
    set_err_emu(100);
    let server_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    let server_addr = server_sock.local_addr().unwrap();

    let client_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    client_sock
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let client_addr = client_sock.local_addr().unwrap();

    let mut client = Client::new(dummy_cfg_for_server(server_addr));
    client.transport.socket = Some(client_sock);
    client.start_inline_reader_session();

    // OrderBook stands in for "a non-sensitive data command": S1 drops plaintext
    // sensitive cmds (Order/Strat/UI/Balance) at decode, so reader-delivery tests
    // use a non-sensitive command (these go through the same generic path).
    let packet = pack_server_packet(&client.cfg.mac_key, Command::OrderBook, &[0xAA, 0xBB]);
    server_sock.send_to(&packet, client_addr).unwrap();

    wait_reader_total_recv(&mut client, packet.len() as u64);
    assert_no_inline_reader_events(
        &mut client,
        "Delphi ErrEmu exits after stats side effects; no protocol/user event",
    );

    assert!(client.connected);
    assert_eq!(client.auth_status, AuthStatus::Connected);
    assert_eq!(client.metrics.total_recv, packet.len() as u64);
    assert!(client.last_online >= 0);
}

#[test]
fn datagram_too_large_errors_are_non_fatal_pmtu_feedback() {
    for code in [90, 10040] {
        let err = std::io::Error::from_raw_os_error(code);
        assert!(is_datagram_too_large_error(&err), "os error {code}");
    }
    assert!(is_pmtu_probe_ack_command(Command::SizeAck.to_byte()));
    assert!(is_pmtu_probe_ack_command(Command::ProbeMTUAck.to_byte()));
    assert!(
        !is_pmtu_probe_ack_command(Command::API.to_byte()),
        "ordinary application data must still be sliced before it can exceed PMTU"
    );
    let bsd_emsgsize = std::io::Error::from_raw_os_error(40);
    assert_eq!(
        is_datagram_too_large_error(&bsd_emsgsize),
        cfg!(any(
            target_os = "macos",
            target_os = "ios",
            target_os = "freebsd",
            target_os = "openbsd",
            target_os = "netbsd",
        )),
    );

    let permission = std::io::Error::from_raw_os_error(13);
    assert!(!is_datagram_too_large_error(&permission));
}

#[test]
fn generic_send_error_logs_without_force_disconnect() {
    let mut client = Client::new(ClientConfig {
        server_ip: "127.0.0.1".to_string(),
        server_port: 3000,
        master_key: [0; 16],
        mac_key: [0; 16],
        transport_mode: TransportMode::V0,
        client_id: 0,
        application: Default::default(),
        ntp_host: None,
        refresh: RefreshConfig::default(),
        market_history: crate::state::MarketHistorySizing::default(),
        allow_trade_aggregation: 0,
    });
    client.transport.socket = Some(std::net::UdpSocket::bind("127.0.0.1:0").unwrap());
    let incompatible_addr: SocketAddr = "[::1]:9".parse().unwrap();

    client.dispatch_send(Command::Ping.to_byte(), &[0xAA], None, incompatible_addr);

    assert_eq!(client.total_sent(), 0, "IPv4 socket → IPv6 addr must fail");
    assert!(
        !client.force_disconnect,
        "Delphi send error only logs; it must not start reconnect"
    );
}

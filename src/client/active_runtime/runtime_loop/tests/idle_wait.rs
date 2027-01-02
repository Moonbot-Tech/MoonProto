use super::*;
use crate::state::MarketHistorySizing;

fn loopback_client(rx: &RuntimeReceiver, peer: &UdpSocket) -> Client {
    let mut client = ready_client();
    client.need_connect = false;
    client.connected = true;
    client.server_token = 1;
    client.authorized = true;
    client.auth_status = AuthStatus::AuthDone;
    client.prev_auth_status = AuthStatus::AuthDone;
    client.encode_cipher = Some(crate::crypto::cipher_from_key(&client.cfg.master_key));
    client.cfg.server_port = peer.local_addr().unwrap().port();
    client.transport.runtime = Some(rx.control.clone());
    client.transport.socket = Some(UdpSocket::bind("127.0.0.1:0").unwrap());
    client.register_recv_poller();
    assert!(client.transport.recv_poller.is_some());
    client
}

#[test]
fn idle_override_is_per_client_and_only_applies_when_idle() {
    let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
    let (public, rx) = queued_public_client();
    let (_other, other_rx) = queued_public_client();
    let mut other = loopback_client(&other_rx, &peer);
    let mut client = loopback_client(&rx, &peer);
    let ms = |client: &mut Client| ProtocolCore { client }.idle_wait_duration().as_millis();
    for (profile, default) in [(MarketHistorySizing::Auto, 5), (MarketHistorySizing::Compact, 30)] {
        client.cfg.market_history = profile;
        assert_eq!(ms(&mut client), default);
        for (requested, expected) in [(0, 5), (5, 5), (66, 66), (101, 100)] {
            public.set_network_idle_wait(Some(Duration::from_millis(requested)));
            assert_eq!(ms(&mut client), expected);
            assert_eq!(ms(&mut other), 5);
        }
        public.set_network_idle_wait(None);
        assert_eq!(ms(&mut client), default);
    }
    public.set_network_idle_wait(Some(Duration::from_millis(80)));
    client.testing_set_domain_ready(false);
    assert_eq!(ms(&mut client), 5);
    client.testing_set_domain_ready(true);
    client.authorized = false;
    assert_eq!(ms(&mut client), 5);

    for priority in [SendPriority::High, SendPriority::Sliced, SendPriority::Wide] {
        let mut client = loopback_client(&rx, &peer);
        assert_eq!(ms(&mut client), 80);
        client.send_cmd(vec![1, 2, 3, 4], Command::UI, priority, true, 6);
        ProtocolCore { client: &mut client }.copy_send_ack_and_check_sening_data(1000);
        assert_eq!(ms(&mut client), 5, "{priority:?}");
    }
}

#[test]
fn order_and_wait_change_wake_the_current_socket_without_consuming_udp_interest() {
    let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
    let (public, rx) = queued_public_client();
    let mut client = loopback_client(&rx, &peer);
    let wait_for_wake = |client: &mut Client| {
        let start = Instant::now();
        let poller = client.transport.recv_poller.as_ref().unwrap();
        let events = &mut client.transport.recv_events;
        assert_eq!(poller.wait(events, Some(Duration::from_secs(2))).unwrap(), 0);
        assert!(start.elapsed() < Duration::from_secs(1), "missed wake");
    };
    public.set_network_idle_wait(Some(Duration::from_millis(90)));
    wait_for_wake(&mut client);
    client.clear_recv_poller();
    client.transport.socket = Some(UdpSocket::bind("127.0.0.1:0").unwrap());
    client.register_recv_poller();
    let orders = public.orders();
    thread::scope(|scope| {
        scope.spawn(move || {
            thread::sleep(Duration::from_millis(10));
            orders.cancel(7u64).unwrap();
        });
        wait_for_wake(&mut client);
    });
    let mut d = crate::events::EventDispatcher::new();
    seed_runtime_order(&mut d, 7, OrderWorkerStatus::BuySet, 1);
    assert!(handle_command(&mut client, &mut d, rx.try_recv().unwrap(), &mut RuntimePending::default()));
    ProtocolCore { client: &mut client }.copy_send_ack_and_check_sening_data(100);
    assert_eq!(client.pending_h[0].cmd, Command::Order.to_byte());
    let addr = client.transport.socket.as_ref().unwrap().local_addr().unwrap();
    peer.send_to(&[1], addr).unwrap();
    let poller = client.transport.recv_poller.as_ref().unwrap();
    assert_eq!(poller.wait(&mut client.transport.recv_events, Some(Duration::from_secs(2))).unwrap(), 1);
}

#[test]
#[ignore = "local UDP idle CPU and command latency benchmark"]
fn bench_network_idle_wait() {
    let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
    for (ms, wake) in [(5, false), (30, false), (5, true), (30, true), (100, true)] {
        let (public, rx) = queued_public_client();
        public.set_network_idle_wait(Some(Duration::from_millis(ms)));
        let mut client = loopback_client(&rx, &peer);
        if !wake {
            // Former behavior: the command channel cannot interrupt a UDP wait.
            client.transport.runtime = None;
            if ms == 30 { client.cfg.market_history = MarketHistorySizing::Compact; }
            client.register_recv_poller();
        }
        let mut core = ProtocolCore { client: &mut client };
        let mut d = crate::events::EventDispatcher::new();
        let mut mode = RunMode::new(&mut d);
        let start = Instant::now();
        let cpu = crate::client::thread_cpu::ThreadCpuTimer::start();
        let mut ticks = 0;
        while start.elapsed() < Duration::from_secs(2) {
            assert!(core.run_step(&mut mode));
            ticks += 1;
        }
        let cycles = cpu.elapsed().cycles;
        let secs = start.elapsed().as_secs_f64();
        assert_eq!(core.idle_wait_duration(), Duration::from_millis(ms));
        let mut samples = Vec::new();
        for _ in 0..32 {
            let orders = public.orders();
            let elapsed = thread::scope(|scope| {
                let producer = scope.spawn(move || {
                    thread::sleep(Duration::from_millis(1));
                    let sent = Instant::now();
                    orders.cancel(7u64).unwrap();
                    sent
                });
                loop {
                    core.wait_for_data();
                    if rx.try_recv().is_ok() { break; }
                }
                let received = Instant::now();
                received.duration_since(producer.join().unwrap())
            });
            samples.push(elapsed.as_micros());
        }
        samples.sort_unstable();
        eprintln!("{ms} ms wake={wake}: {:.1} ticks/s, {:?} cycles/s, cancel enqueue to drain p50/p95 {}/{} us",
            ticks as f64 / secs, cycles.map(|c| (c as f64 / secs) as u64), samples[16], samples[30]);
    }
}

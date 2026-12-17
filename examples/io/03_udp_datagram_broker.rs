//! Non-blocking `raf::io` UDP Datagram Server & Connected Client (`v0.2.0`).
//!
//! Demonstrates:
//! - `UdpEndpoint::bind`: connectionless UDP server with reusable `BytesMut`
//!   slab-pool zero-per-datagram-malloc receives and bounded outbound queue.
//! - `UdpEndpoint::connect_host("localhost", port, ...)`: kernel-filtered
//!   connected UDP client with demand-driven `ReadControlHandle` support.
//! - `XxxConfig + XxxActor::new(cfg)` actor construction pattern.
//!
//! Run with:
//! ```bash
//! cargo run --features io --example io_03_udp_datagram_broker
//! ```

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use bytes::Bytes;
use raf::io::{UdpConfig, UdpEndpoint, UdpEvent, UdpHandle};
use raf::prelude::*;
use tokio::sync::Notify;

#[derive(Clone, Debug)]
struct UdpEv(UdpEvent);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.io.udp_broker")]
enum UdpBrokerProto {
    Event(UdpEv),
}

// ── Connectionless UDP Echo Server Actor ─────────────────────────────────────

struct UdpEchoServerConfig {
    prefix: &'static str,
    handle_slot: Arc<Mutex<Option<UdpHandle>>>,
}

struct UdpEchoServerActor {
    prefix: &'static str,
    handle_slot: Arc<Mutex<Option<UdpHandle>>>,
    echoed: usize,
}

impl UdpEchoServerActor {
    #[inline]
    fn new(cfg: UdpEchoServerConfig) -> Self {
        Self {
            prefix: cfg.prefix,
            handle_slot: cfg.handle_slot,
            echoed: 0,
        }
    }
}

impl Actor for UdpEchoServerActor {
    type Protocol = UdpBrokerProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        println!(
            "[udp-server] exited ({reason:?}), echoed {} datagrams",
            self.echoed
        );
    }
}

impl UdpBrokerProtoHandler for UdpEchoServerActor {
    fn handle_event(&mut self, ctx: &mut Context<Self>, msg: UdpEv) {
        match msg.0 {
            UdpEvent::Datagram {
                peer_addr, data, ..
            } => {
                self.echoed += 1;
                let text = std::str::from_utf8(&data).unwrap_or("<bin>");
                let reply = Bytes::from(format!("{}{text}", self.prefix));
                if let Some(handle) = self.handle_slot.lock().unwrap().as_ref() {
                    let _ = handle.try_send_to(peer_addr, reply);
                }
            }
            UdpEvent::Closed { reason, .. } => {
                println!("[udp-server] closed: {reason:?}");
                ctx.quit(ExitReason::Normal);
            }
            UdpEvent::Sent { .. } | UdpEvent::Passivated { .. } => {}
        }
    }
}

// ── Connected UDP Client Sink Actor ──────────────────────────────────────────

struct UdpClientConfig {
    expected: usize,
    received: Arc<AtomicUsize>,
    done: Arc<Notify>,
}

struct UdpClientActor {
    expected: usize,
    received: Arc<AtomicUsize>,
    done: Arc<Notify>,
}

impl UdpClientActor {
    #[inline]
    fn new(cfg: UdpClientConfig) -> Self {
        Self {
            expected: cfg.expected,
            received: cfg.received,
            done: cfg.done,
        }
    }
}

impl Actor for UdpClientActor {
    type Protocol = UdpBrokerProto;
}

impl UdpBrokerProtoHandler for UdpClientActor {
    fn handle_event(&mut self, ctx: &mut Context<Self>, msg: UdpEv) {
        match msg.0 {
            UdpEvent::Datagram {
                peer_addr, data, ..
            } => {
                let text = std::str::from_utf8(&data).unwrap_or("<bin>");
                let n = self.received.fetch_add(1, Ordering::AcqRel) + 1;
                println!("[udp-client] datagram #{n} from {peer_addr}: {text:?}");
                if n >= self.expected {
                    self.done.notify_waiters();
                }
            }
            UdpEvent::Closed { .. } => {
                self.done.notify_waiters();
                ctx.quit(ExitReason::Normal);
            }
            UdpEvent::Sent { .. } | UdpEvent::Passivated { .. } => {}
        }
    }
}

fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("start ActorSystem");

    sys.block_on(async {
        let handle_slot = Arc::new(Mutex::new(None));
        let server_actor = sys
            .spawn_ready(UdpEchoServerActor::new(UdpEchoServerConfig {
                prefix: "echo:",
                handle_slot: Arc::clone(&handle_slot),
            }))
            .await
            .expect("spawn UdpEchoServerActor");

        let server_handle = UdpEndpoint::bind(
            &sys,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            UdpConfig::default(),
            server_actor.clone(),
            UdpEv,
        )
        .await
        .expect("bind UdpEndpoint");
        *handle_slot.lock().unwrap() = Some(server_handle.clone());
        println!("[udp-server] bound on {}", server_handle.local_addr());

        let expected = 5usize;
        let received = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(Notify::new());
        let client_actor = sys
            .spawn_ready(UdpClientActor::new(UdpClientConfig {
                expected,
                received: Arc::clone(&received),
                done: Arc::clone(&done),
            }))
            .await
            .expect("spawn UdpClientActor");

        let client_handle = UdpEndpoint::connect_host(
            &sys,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            "localhost",
            server_handle.local_addr().port(),
            UdpConfig::default(),
            client_actor.clone(),
            UdpEv,
        )
        .await
        .expect("connect UdpEndpoint to localhost");

        for i in 1..=expected {
            client_handle
                .send_async(Bytes::from(format!("ping-{i}")))
                .await
                .expect("UDP send_async");
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let notified = done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if received.load(Ordering::Acquire) >= expected {
                break;
            }
            tokio::time::timeout_at(deadline, notified)
                .await
                .expect("UDP echo timeout");
        }

        client_handle.close();
        server_handle.close();
        *handle_slot.lock().unwrap() = None;
        client_actor.kill();
        server_actor.kill();
    });

    sys.shutdown_blocking().expect("shutdown ActorSystem");
}

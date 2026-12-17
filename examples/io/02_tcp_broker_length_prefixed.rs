//! Centralized `raf::io` TCP Broker with `ReadPolicy::LengthPrefixed` and
//! credit-based `ReadControlHandle` backpressure (`v0.2.0`, counterpart to C++
//! CAF `libcaf_io::broker`).
//!
//! Demonstrates:
//! - `TcpServer::bind_broker`: funnels all accepted sockets into one broker
//!   actor with strict `NewConnection`-before-first-`Data` ordering.
//! - `start_halted: true` + `ReadControlHandle::trigger_n(credits)` +
//!   `TcpServerEvent::Passivated` demand-driven flow control so a fast TCP peer
//!   cannot flood the broker actor.
//! - `XxxConfig + XxxActor::new(cfg)` construction pattern.
//!
//! Run with:
//! ```bash
//! cargo run --features io --example io_02_tcp_broker_length_prefixed
//! ```

use std::collections::HashMap;
use std::time::Duration;

use raf::io::{
    ConnId, LengthEndian, ReadControlHandle, ReadPolicy, TcpConnConfig, TcpServer, TcpServerConfig,
    TcpServerEvent, TcpWriterHandle,
};
use raf::prelude::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Clone, Debug)]
struct BrokerEv(TcpServerEvent);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.io.tcp_broker_lp")]
enum BrokerProto {
    Event(BrokerEv),
}

struct BrokerConfig {
    batch_credits: usize,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self { batch_credits: 2 }
    }
}

struct ConnState {
    writer: TcpWriterHandle,
    read_ctrl: ReadControlHandle,
}

struct FramingBrokerActor {
    batch_credits: usize,
    conns: HashMap<ConnId, ConnState>,
    passivated_count: usize,
}

impl FramingBrokerActor {
    #[inline]
    fn new(cfg: BrokerConfig) -> Self {
        Self {
            batch_credits: cfg.batch_credits,
            conns: HashMap::new(),
            passivated_count: 0,
        }
    }
}

impl Actor for FramingBrokerActor {
    type Protocol = BrokerProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        println!(
            "[broker] exited ({reason:?}); observed {} passivated refill cycles",
            self.passivated_count
        );
    }
}

impl BrokerProtoHandler for FramingBrokerActor {
    fn handle_event(&mut self, _ctx: &mut Context<Self>, msg: BrokerEv) {
        match msg.0 {
            TcpServerEvent::NewConnection {
                conn_id,
                peer_addr,
                writer,
                read_control,
                ..
            } => {
                println!(
                    "[broker] new connection {conn_id} from {peer_addr}; granting {} initial frame credits",
                    self.batch_credits
                );
                read_control.trigger_n(self.batch_credits);
                self.conns.insert(
                    conn_id,
                    ConnState {
                        writer,
                        read_ctrl: read_control,
                    },
                );
            }
            TcpServerEvent::Data { conn_id, data } => {
                // `include_header: false` delivers the pure body payload; reply with uppercase!
                let upper = data.to_ascii_uppercase();
                if let Some(st) = self.conns.get(&conn_id) {
                    let mut reply = Vec::with_capacity(4 + upper.len());
                    reply.extend_from_slice(&(upper.len() as u32).to_be_bytes());
                    reply.extend_from_slice(&upper);
                    let _ = st.writer.try_write(bytes::Bytes::from(reply));
                }
            }
            TcpServerEvent::Passivated { conn_id } => {
                self.passivated_count += 1;
                if let Some(st) = self.conns.get(&conn_id) {
                    println!(
                        "[broker] {conn_id} passivated -> refilling {} credits",
                        self.batch_credits
                    );
                    st.read_ctrl.trigger_n(self.batch_credits);
                }
            }
            TcpServerEvent::Closed {
                conn_id, reason, ..
            } => {
                println!("[broker] {conn_id} closed ({reason:?})");
                self.conns.remove(&conn_id);
            }
            TcpServerEvent::WriteAck { .. } | TcpServerEvent::AcceptorClosed { .. } => {}
        }
    }
}

fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("start ActorSystem");

    sys.block_on(async {
        let broker = sys
            .spawn_ready(FramingBrokerActor::new(BrokerConfig { batch_credits: 2 }))
            .await
            .expect("spawn FramingBrokerActor");

        let server_cfg = TcpServerConfig {
            conn: TcpConnConfig {
                read_policy: ReadPolicy::LengthPrefixed {
                    header_bytes: 4,
                    max_frame_len: 4096,
                    endian: LengthEndian::Big,
                    include_header: false,
                },
                start_halted: true,
                ..TcpConnConfig::default()
            },
            ..TcpServerConfig::default()
        };

        let server = TcpServer::bind_broker(&sys, server_cfg, broker.clone(), BrokerEv)
            .await
            .expect("bind centralized TCP broker");

        // Send 6 pipelined frames in a single write (coalesced/sticky TCP stream!).
        let mut raw_client = TcpStream::connect(server.local_addr())
            .await
            .expect("connect raw TcpStream");
        let messages = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta"];
        let mut batch = Vec::new();
        for m in &messages {
            batch.extend_from_slice(&(m.len() as u32).to_be_bytes());
            batch.extend_from_slice(m.as_bytes());
        }
        raw_client.write_all(&batch).await.unwrap();

        for expected in &messages {
            let mut hdr = [0u8; 4];
            tokio::time::timeout(Duration::from_secs(5), raw_client.read_exact(&mut hdr))
                .await
                .expect("read header timeout")
                .unwrap();
            let len = u32::from_be_bytes(hdr) as usize;
            let mut body = vec![0u8; len];
            raw_client.read_exact(&mut body).await.unwrap();
            let reply = String::from_utf8(body).unwrap();
            assert_eq!(reply, expected.to_ascii_uppercase());
            println!("[client] {expected} -> {reply}");
        }

        drop(raw_client);
        server.close();
        broker.kill();
    });

    sys.shutdown_blocking().expect("shutdown ActorSystem");
}

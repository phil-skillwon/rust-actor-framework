//! Non-blocking `raf::io` TCP Per-Connection Echo Server & Client (`v0.2.0`).
//!
//! Demonstrates:
//! - `TcpServer::bind_per_connection`: spawns one fault-isolated RAF actor per
//!   accepted socket across Tokio worker threads with RAII `max_connections`
//!   enforcement.
//! - `TcpClient::connect_host("localhost", port, ...)`: async RFC 8305
//!   Happy-Eyeballs connection with `ReadPolicy::LengthPrefixed` zero-copy frame
//!   slicing.
//! - RAF's recommended `XxxConfig + XxxActor::new(cfg)` actor construction style
//!   and graceful TCP half-close (`shutdown_write`) + system shutdown.
//!
//! Run with:
//! ```bash
//! cargo run --features io --example io_01_tcp_echo_server_and_client
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use raf::io::{
    ConnId, LengthEndian, ReadPolicy, TcpClient, TcpConnConfig, TcpConnEvent, TcpServer,
    TcpServerConfig, TcpWriterHandle,
};
use raf::prelude::*;
use tokio::sync::Notify;

#[derive(Clone, Debug)]
struct SocketEv(TcpConnEvent);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.io.tcp_echo")]
enum TcpEchoProto {
    Event(SocketEv),
}

// ── Per-Connection Server Actor ──────────────────────────────────────────────

struct EchoSessionConfig {
    conn_id: ConnId,
    writer: TcpWriterHandle,
}

struct EchoSessionActor {
    conn_id: ConnId,
    writer: TcpWriterHandle,
    frames_echoed: usize,
}

impl EchoSessionActor {
    #[inline]
    fn new(cfg: EchoSessionConfig) -> Self {
        Self {
            conn_id: cfg.conn_id,
            writer: cfg.writer,
            frames_echoed: 0,
        }
    }
}

impl Actor for EchoSessionActor {
    type Protocol = TcpEchoProto;

    fn on_exit(&mut self, _ctx: &mut Context<Self>, reason: ExitReason) {
        println!(
            "[server {}] session exited ({reason:?}), echoed {} frames",
            self.conn_id, self.frames_echoed
        );
    }
}

impl TcpEchoProtoHandler for EchoSessionActor {
    fn handle_event(&mut self, ctx: &mut Context<Self>, msg: SocketEv) {
        match msg.0 {
            TcpConnEvent::Data { data, .. } => {
                self.frames_echoed += 1;
                // `include_header: true` lets us echo the exact framed Bytes zero-copy!
                let _ = self.writer.try_write(data);
            }
            TcpConnEvent::Closed { reason, .. } => {
                println!("[server {}] closed: {reason:?}", self.conn_id);
                ctx.quit(ExitReason::Normal);
            }
            TcpConnEvent::WriteAck { .. } | TcpConnEvent::Passivated { .. } => {}
        }
    }
}

// ── Client Receiver Actor ────────────────────────────────────────────────────

struct ClientSinkConfig {
    expected_frames: usize,
    received: Arc<AtomicUsize>,
    done: Arc<Notify>,
}

struct ClientSinkActor {
    expected_frames: usize,
    received: Arc<AtomicUsize>,
    done: Arc<Notify>,
}

impl ClientSinkActor {
    #[inline]
    fn new(cfg: ClientSinkConfig) -> Self {
        Self {
            expected_frames: cfg.expected_frames,
            received: cfg.received,
            done: cfg.done,
        }
    }
}

impl Actor for ClientSinkActor {
    type Protocol = TcpEchoProto;
}

impl TcpEchoProtoHandler for ClientSinkActor {
    fn handle_event(&mut self, ctx: &mut Context<Self>, msg: SocketEv) {
        match msg.0 {
            TcpConnEvent::Data { data, .. } => {
                let body = std::str::from_utf8(&data[4..]).unwrap_or("<binary>");
                let count = self.received.fetch_add(1, Ordering::AcqRel) + 1;
                println!("[client] echoed frame #{count}: {body:?}");
                if count >= self.expected_frames {
                    self.done.notify_waiters();
                }
            }
            TcpConnEvent::Closed { .. } => {
                self.done.notify_waiters();
                ctx.quit(ExitReason::Normal);
            }
            TcpConnEvent::WriteAck { .. } | TcpConnEvent::Passivated { .. } => {}
        }
    }
}

fn encode_len_prefixed(body: &str) -> Bytes {
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(body.as_bytes());
    Bytes::from(frame)
}

fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("start ActorSystem");

    sys.block_on(async {
        let framing = ReadPolicy::LengthPrefixed {
            header_bytes: 4,
            max_frame_len: 16 * 1024,
            endian: LengthEndian::Big,
            include_header: true,
        };

        let server_cfg = TcpServerConfig {
            max_connections: Some(64),
            conn: TcpConnConfig {
                read_policy: framing,
                ..TcpConnConfig::default()
            },
            ..TcpServerConfig::default()
        };

        let sys_accept = sys.clone();
        let server = TcpServer::bind_per_connection(
            &sys,
            server_cfg,
            move |conn_id, peer, writer, _read_ctrl| {
                println!("[server] accepted {conn_id} from {peer}");
                let actor = sys_accept
                    .spawn(EchoSessionActor::new(EchoSessionConfig { conn_id, writer }))?;
                Ok((actor, SocketEv))
            },
        )
        .await
        .expect("bind TCP echo server");
        let port = server.local_addr().port();
        println!("[server] listening on {}", server.local_addr());

        let expected = 4usize;
        let received = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(Notify::new());
        let client_actor = sys
            .spawn_ready(ClientSinkActor::new(ClientSinkConfig {
                expected_frames: expected,
                received: Arc::clone(&received),
                done: Arc::clone(&done),
            }))
            .await
            .expect("spawn ClientSinkActor");

        let client_cfg = TcpConnConfig {
            read_policy: framing,
            ..TcpConnConfig::default()
        };
        let conn = TcpClient::connect_host(
            &sys,
            "localhost",
            port,
            client_cfg,
            client_actor.clone(),
            SocketEv,
        )
        .await
        .expect("connect TcpClient to localhost");

        for i in 1..=expected {
            conn.writer()
                .write_async(encode_len_prefixed(&format!("hello-raf-io-{i}")))
                .await
                .expect("write framed message");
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
                .expect("echo responses timed out");
        }

        // Graceful TCP half-close + clean server shutdown.
        conn.writer().shutdown_write();
        conn.close();
        server.close();
        client_actor.kill();
    });

    sys.shutdown_blocking().expect("shutdown ActorSystem");
}

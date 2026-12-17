//! Lightweight, zero-`axum` Prometheus `/metrics` exposition & `SystemSnapshot`
//! observability example (`v0.2.0`).
//!
//! Demonstrates:
//! - Installing `raf_metrics_prometheus::install_recorder()` with RAF's
//!   pre-configured microsecond-to-second latency buckets.
//! - Driving typed RAF actors constructed via `XxxConfig + XxxActor::new(cfg)`.
//! - Serving `GET /metrics` over a minimal Tokio `TcpListener` bound to
//!   `ActorSystem::shutdown_signal()`.
//! - Scraping both `raf_*` runtime metrics and Linux `/proc/self` RSS/FD gauges
//!   alongside point-in-time `ActorSystem::snapshot()`.
//!
//! Run with:
//! ```bash
//! cargo run -p raf-metrics-prometheus --example prometheus_metrics
//! ```

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use raf::prelude::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Clone, Debug)]
struct Add(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.prometheus.counter")]
enum CounterProto {
    #[request(reply = u64)]
    Add(Add),
}

struct CounterConfig {
    initial: u64,
}

struct CounterActor {
    total: u64,
}

impl CounterActor {
    #[inline]
    const fn new(cfg: CounterConfig) -> Self {
        Self { total: cfg.initial }
    }
}

impl Actor for CounterActor {
    type Protocol = CounterProto;
}

impl CounterProtoHandler for CounterActor {
    fn handle_add(&mut self, _ctx: &mut Context<Self>, msg: Add) -> u64 {
        self.total += msg.0;
        self.total
    }
}

fn main() {
    let recorder =
        raf_metrics_prometheus::install_recorder(true).expect("install global Prometheus recorder");

    let cfg = ActorSystemConfig {
        // Sample every batch in this short demo so histogram buckets populate immediately.
        metrics_sample_rate_mask: 0,
        ..ActorSystemConfig::default()
    };
    let sys = ActorSystem::new(cfg).expect("start ActorSystem");

    sys.block_on(async {
        let counter = sys
            .spawn_ready(CounterActor::new(CounterConfig { initial: 10 }))
            .await
            .expect("spawn CounterActor");
        let client = sys.async_client();

        for n in 1..=5u64 {
            let sum = client
                .mail(Add(n))
                .request(&counter, Duration::from_secs(5))
                .await
                .expect("counter ask");
            println!("[client] Add({n}) -> total={sum}");
        }

        // Start zero-axum lightweight `GET /metrics` exporter bound to system shutdown.
        let (addr, _exporter) = recorder
            .spawn_http_exporter_bound(&sys, SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
            .expect("bind Prometheus exporter");
        println!("[exporter] serving GET http://{addr}/metrics");

        let mut stream = TcpStream::connect(addr).await.expect("connect exporter");
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).await.unwrap();

        let snap = sys.snapshot();
        println!(
            "[snapshot] node={} active_user_actors={} in_flight_requests={}",
            snap.node_id, snap.active_user_actors, snap.in_flight_user_requests
        );

        println!("[scrape] sample RAF metrics:");
        for line in resp.lines() {
            if line.starts_with("raf_") && !line.starts_with('#') {
                println!("  {line}");
            }
        }

        counter.kill();
    });

    sys.shutdown_blocking().expect("shutdown ActorSystem");
}

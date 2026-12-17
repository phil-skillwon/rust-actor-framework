//! Lightweight `raf-console` `SystemSnapshot` + HTTP `/metrics` scrape demo (`S64`).
//!
//! Demonstrates:
//! - Spawning typed actors via `XxxConfig + XxxActor::new(cfg)` and registering
//!   named services in `ActorSystem`.
//! - Exposing a minimal `GET /metrics` TCP endpoint on `127.0.0.1:0`.
//! - Capturing a combined `ConsoleReport` (`ActorSystem::snapshot()` + native
//!   `tokio::net::TcpStream` `/metrics` scrape) and rendering both Table and JSON.
//!
//! Run with:
//! ```bash
//! cargo run -p raf-console --example console_demo
//! ```

use std::time::Duration;

use raf::prelude::*;
use raf_console::{ConsoleReport, OutputFormat};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Clone, Debug)]
struct RecordLatency(u64);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.console.telemetry_actor")]
enum TelemetryProto {
    #[request(reply = u64)]
    Record(RecordLatency),
}

struct TelemetryActorConfig {
    service_name: &'static str,
    base_count: u64,
}

struct TelemetryActor {
    service_name: &'static str,
    samples: u64,
}

impl TelemetryActor {
    #[inline]
    const fn new(cfg: TelemetryActorConfig) -> Self {
        Self {
            service_name: cfg.service_name,
            samples: cfg.base_count,
        }
    }
}

impl Actor for TelemetryActor {
    type Protocol = TelemetryProto;
}

impl TelemetryProtoHandler for TelemetryActor {
    fn handle_record(&mut self, _ctx: &mut Context<Self>, msg: RecordLatency) -> u64 {
        let _ = (self.service_name, msg.0);
        self.samples += 1;
        self.samples
    }
}

fn main() {
    let sys = ActorSystem::new(ActorSystemConfig {
        node_name: Some("console-demo-node".to_owned()),
        ..ActorSystemConfig::default()
    })
    .expect("start ActorSystem");

    sys.block_on(async {
        let gateway = sys
            .spawn_ready(TelemetryActor::new(TelemetryActorConfig {
                service_name: "gateway",
                base_count: 0,
            }))
            .await
            .expect("spawn gateway actor");
        sys.register("svc.gateway", gateway.clone())
            .expect("register svc.gateway");

        let client = sys.async_client();
        let total = client
            .mail(RecordLatency(42))
            .request(&gateway, Duration::from_secs(1))
            .await
            .expect("record latency");

        // Minimal one-shot Prometheus HTTP endpoint on loopback port 0.
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback listener");
        let addr = listener.local_addr().unwrap();
        sys.spawn_detached(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut req_buf = [0u8; 512];
                let _ = stream.read(&mut req_buf).await;
                let body = format!(
                    "# TYPE raf_actor_processed_messages_total counter\n\
                     raf_actor_processed_messages_total{{protocol=\"example.console.telemetry_actor\"}} {total}\n\
                     raf_system_active_actors{{kind=\"event\"}} 1\n"
                );
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });

        let metrics_url = format!("http://{addr}/metrics");
        let report = ConsoleReport::capture(&sys, Some(&metrics_url), Duration::from_secs(2))
            .await
            .expect("capture console report");

        println!("{}", report.render(OutputFormat::Table));
        println!("JSON:\n{}", report.render(OutputFormat::Json));

        gateway.kill();
    });

    sys.shutdown_blocking().expect("shutdown ActorSystem");
}

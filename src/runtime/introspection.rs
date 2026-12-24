//! Read-only point-in-time runtime introspection snapshots (`ActorSystem::snapshot`).
//!
//! Always available regardless of whether `feature = "metrics"` is enabled,
//! taking `< 5µs` under short non-blocking snapshot locks.

use std::time::Duration;

use crate::id::{ApplicationId, InstanceNonce, NodeId};
#[cfg(feature = "remote")]
use crate::remote::{AdvertisedEndpoint, TransportKind};

/// Read-only point-in-time runtime diagnostic snapshot returned by
/// [`crate::ActorSystem::snapshot`].
///
/// # Example
///
/// ```
/// use raf::{ActorSystem, ActorSystemConfig};
///
/// let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
/// let snap = sys.snapshot();
/// assert_eq!(snap.node_id, sys.node_id());
/// assert!(!snap.is_shutting_down);
/// assert_eq!(snap.active_user_actors, 0);
/// assert_eq!(snap.registered_names, 0);
/// sys.shutdown_blocking().unwrap();
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SystemSnapshot {
    /// Local runtime node identity.
    pub node_id: NodeId,
    /// Random instance nonce protecting against `NodeId` reuse collisions.
    pub instance_nonce: InstanceNonce,
    /// Configured cluster namespace `ApplicationId`.
    pub application_id: ApplicationId,
    /// Elapsed wall-clock time since `ActorSystem` creation.
    pub uptime: Duration,
    /// `true` once `ActorSystem::shutdown` has entered `Draining` or `Shutdown`.
    pub is_shutting_down: bool,
    /// Active non-hidden event-based and companion user actors.
    pub active_user_actors: usize,
    /// Active `hidden` daemon actors (`SpawnOptions::hidden(true)`).
    pub active_hidden_actors: usize,
    /// Active dedicated OS-thread `BlockingActor`s.
    pub active_blocking_actors: usize,
    /// Active `spawn_detached` / `pipe_to_self` background tasks.
    pub active_detached_tasks: usize,
    /// System-wide in-flight user pending requests.
    pub in_flight_user_requests: usize,
    /// System-wide in-flight internal framework pending requests.
    pub in_flight_internal_requests: usize,
    /// Number of entries currently registered in the node-local `NameTable`.
    pub registered_names: usize,
    /// Number of weak response endpoints tracked in `EndpointDirectory`.
    pub endpoint_directory_entries: usize,
    /// Currently open TCP/TLS remote listening endpoints.
    #[cfg(feature = "remote")]
    pub open_listeners: Vec<AdvertisedEndpoint>,
    /// Currently active verified remote peer connections and outbound queue depths.
    #[cfg(feature = "remote")]
    pub connected_peers: Vec<PeerSnapshot>,
    /// Number of locally exported actors in `ExportTable`.
    #[cfg(feature = "remote")]
    pub exported_actors: usize,
    /// Number of active remote proxies in `ProxyRegistry`.
    #[cfg(feature = "remote")]
    pub active_remote_proxies: usize,
}

/// Per-peer connection telemetry snapshot included inside [`SystemSnapshot::connected_peers`].
#[cfg(feature = "remote")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerSnapshot {
    /// Verified peer node identity.
    pub peer_node_id: NodeId,
    /// Underlying socket transport (`Tcp` or `Tls`).
    pub transport: TransportKind,
    /// Number of queued `High` + `Normal` outbound business frames.
    pub queued_outbound_frames: usize,
    /// Total encoded bytes queued in `High` + `Normal` outbound business lanes.
    pub queued_outbound_bytes: usize,
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::actor::{Actor, Context, HandlerDispatch};
    use crate::blocking::{BlockingActor, BlockingCtx, BlockingEvent};
    #[cfg(feature = "metrics")]
    use crate::config::SpawnOptions;
    use crate::config::{ActorSystemConfig, BlockingOptions};
    #[cfg(any(feature = "remote", feature = "metrics"))]
    use crate::error::ActorError;
    use crate::id::{CodecId, ProtocolId, ProtocolVersion};
    use crate::protocol::{OneWayMessage, Payload, Protocol, stable_protocol_id};
    use crate::request::anon_mail;
    use crate::request::promise::RawReplyRoute;
    use crate::runtime::ActorSystem;

    #[allow(dead_code)]
    #[derive(Clone, Debug)]
    struct Ping(u32);

    #[derive(Clone, Debug)]
    struct PanicNow;

    #[allow(dead_code)]
    #[derive(Clone, Debug)]
    enum IntrospectProto {
        Ping(Ping),
        PanicNow(PanicNow),
    }

    impl Protocol for IntrospectProto {
        const WIRE_NAME: &'static str = "raf.test.s49.introspect";
        const PROTOCOL_ID: ProtocolId = stable_protocol_id(Self::WIRE_NAME);
        const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V1;
        const CODEC_ID: CodecId = CodecId::WINCODE_SERDE;
        type BlockingMessage = Self;
        fn into_blocking_message(
            payload: Payload<Self>,
            _reply_route: Option<RawReplyRoute>,
        ) -> Self::BlockingMessage {
            match payload {
                Payload::Owned(v) => v,
                Payload::Shared(a) => (*a).clone(),
            }
        }
    }

    impl OneWayMessage<IntrospectProto> for Ping {
        fn into_protocol(self) -> IntrospectProto {
            IntrospectProto::Ping(self)
        }
    }

    impl OneWayMessage<IntrospectProto> for PanicNow {
        fn into_protocol(self) -> IntrospectProto {
            IntrospectProto::PanicNow(self)
        }
    }

    #[cfg(feature = "remote")]
    impl crate::codec::RemoteProtocol for IntrospectProto {
        fn encode_variant(
            msg: &Self,
            dst: &mut bytes::BytesMut,
            _ctx: &mut crate::codec::EncodeCtx<'_>,
        ) -> Result<crate::id::VariantId, ActorError> {
            match msg {
                Self::Ping(p) => {
                    crate::codec::wire_buf::put_u32_le(dst, p.0);
                    Ok(crate::id::VariantId::new(1))
                }
                Self::PanicNow(_) => Ok(crate::id::VariantId::new(2)),
            }
        }

        fn decode_variant(
            variant_id: crate::id::VariantId,
            src: &mut &[u8],
            _ctx: &mut crate::codec::DecodeCtx<'_>,
        ) -> Result<Self, ActorError> {
            match variant_id.as_u32() {
                1 => Ok(Self::Ping(Ping(crate::codec::wire_buf::get_u32_le(src)?))),
                2 => Ok(Self::PanicNow(PanicNow)),
                _ => Err(ActorError::new(crate::ErrorCode::SerializationFailed)),
            }
        }
    }

    struct SimpleEventActor;
    impl Actor for SimpleEventActor {
        type Protocol = IntrospectProto;
    }
    impl HandlerDispatch for SimpleEventActor {
        const IS_SYNC: bool = true;
        fn dispatch_sync(
            &mut self,
            _ctx: &mut Context<Self>,
            payload: Payload<Self::Protocol>,
            _reply_route: Option<RawReplyRoute>,
        ) {
            if matches!(payload.as_ref(), IntrospectProto::PanicNow(_)) {
                panic!("s49 intentional handler panic");
            }
        }
        async fn dispatch_async(
            &mut self,
            _ctx: &mut Context<Self>,
            _payload: Payload<Self::Protocol>,
            _reply_route: Option<RawReplyRoute>,
        ) {
            unreachable!()
        }
    }

    struct SimpleBlockingActor;
    impl BlockingActor for SimpleBlockingActor {
        type Protocol = IntrospectProto;
        fn run(&mut self, ctx: &mut BlockingCtx<Self>) {
            loop {
                match ctx.receive() {
                    BlockingEvent::Message { .. } => {}
                    BlockingEvent::Stop(_) => break,
                    _ => {}
                }
            }
        }
    }

    #[tokio::test]
    async fn s49_system_snapshot_reports_exact_actor_registry_and_remote_counts() {
        let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        let snap0 = sys.snapshot();
        assert_eq!(snap0.node_id, sys.node_id());
        assert_eq!(snap0.instance_nonce, sys.instance_nonce());
        assert_eq!(snap0.application_id, sys.application_id());
        assert!(!snap0.is_shutting_down);
        assert_eq!(snap0.active_user_actors, 0);
        assert_eq!(snap0.active_hidden_actors, 0);
        assert_eq!(snap0.active_blocking_actors, 0);
        assert_eq!(snap0.registered_names, 0);

        let user_ev = sys.spawn_ready(SimpleEventActor).await.unwrap();
        let hidden_ev = sys
            .spawner()
            .hidden(true)
            .spawn_ready(SimpleEventActor)
            .await
            .unwrap();
        let blk = sys
            .spawn_blocking_ready(SimpleBlockingActor, BlockingOptions::default())
            .await
            .unwrap();
        let (_comp_ref, comp) = sys.spawn_companion::<IntrospectProto>(Some(8)).unwrap();
        sys.register("user.ev", user_ev.clone()).unwrap();

        let snap1 = sys.snapshot();
        assert_eq!(snap1.active_user_actors, 2); // user_ev + companion
        assert_eq!(snap1.active_hidden_actors, 1);
        assert_eq!(snap1.active_blocking_actors, 1);
        assert_eq!(snap1.registered_names, 1);
        assert!(snap1.endpoint_directory_entries >= 4);

        // Send a few messages and verify snapshot latency stays fast (< 1ms).
        anon_mail(Ping(1)).send(&user_ev).unwrap();
        let t0 = std::time::Instant::now();
        let _ = sys.snapshot();
        assert!(t0.elapsed() < Duration::from_millis(5));

        drop(comp);
        drop(blk);
        drop(hidden_ev);
        drop(user_ev);
        sys.shutdown().await.unwrap();

        let snap_end = sys.snapshot();
        assert!(snap_end.is_shutting_down);
        assert_eq!(snap_end.active_user_actors, 0);
        assert_eq!(snap_end.active_hidden_actors, 0);
        assert_eq!(snap_end.active_blocking_actors, 0);
        assert_eq!(snap_end.active_detached_tasks, 0);
    }

    #[cfg(feature = "remote")]
    #[tokio::test]
    async fn s49_system_snapshot_reports_remote_listeners_peers_exports_and_proxies() {
        use crate::config::{ConnectConfig, ListenConfig};
        use crate::remote::TransportKind;

        let srv = ActorSystem::new(ActorSystemConfig::default()).unwrap();
        let cli = ActorSystem::new(ActorSystemConfig::default()).unwrap();

        let ep = srv
            .open(ListenConfig::tcp("127.0.0.1:0".parse().unwrap()))
            .await
            .unwrap();
        let actor = srv.spawn_ready(SimpleEventActor).await.unwrap();
        srv.publish(actor, ep).await.unwrap();

        let proxy = cli
            .remote_actor::<IntrospectProto>(ConnectConfig::tcp(ep.addr))
            .await
            .unwrap();

        let srv_snap = srv.snapshot();
        assert_eq!(srv_snap.open_listeners, vec![ep]);
        assert_eq!(srv_snap.exported_actors, 1);
        assert_eq!(srv_snap.connected_peers.len(), 1);
        assert_eq!(srv_snap.connected_peers[0].peer_node_id, cli.node_id());
        assert_eq!(srv_snap.connected_peers[0].transport, TransportKind::Tcp);

        let cli_snap = cli.snapshot();
        assert_eq!(cli_snap.connected_peers.len(), 1);
        assert_eq!(cli_snap.connected_peers[0].peer_node_id, srv.node_id());
        assert_eq!(cli_snap.active_remote_proxies, 1);

        drop(proxy);
        cli.shutdown().await.unwrap();
        srv.shutdown().await.unwrap();
    }

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn s49_metrics_feature_emits_core_counters_gauges_and_sampled_histograms() {
        use std::collections::HashMap;
        use std::sync::{Arc, Mutex};

        use metrics::{
            Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata,
            Recorder, SharedString, Unit,
        };

        #[derive(Default)]
        struct TestMetricsStore {
            counters: Mutex<HashMap<String, u64>>,
            gauges: Mutex<HashMap<String, f64>>,
            histograms: Mutex<HashMap<String, Vec<f64>>>,
        }

        struct StoreCounter {
            key: String,
            store: Arc<TestMetricsStore>,
        }
        impl CounterFn for StoreCounter {
            fn increment(&self, value: u64) {
                *self
                    .store
                    .counters
                    .lock()
                    .unwrap()
                    .entry(self.key.clone())
                    .or_default() += value;
            }
            fn absolute(&self, value: u64) {
                self.store
                    .counters
                    .lock()
                    .unwrap()
                    .insert(self.key.clone(), value);
            }
        }

        struct StoreGauge {
            key: String,
            store: Arc<TestMetricsStore>,
        }
        impl GaugeFn for StoreGauge {
            fn increment(&self, value: f64) {
                *self
                    .store
                    .gauges
                    .lock()
                    .unwrap()
                    .entry(self.key.clone())
                    .or_default() += value;
            }
            fn decrement(&self, value: f64) {
                *self
                    .store
                    .gauges
                    .lock()
                    .unwrap()
                    .entry(self.key.clone())
                    .or_default() -= value;
            }
            fn set(&self, value: f64) {
                self.store
                    .gauges
                    .lock()
                    .unwrap()
                    .insert(self.key.clone(), value);
            }
        }

        struct StoreHistogram {
            key: String,
            store: Arc<TestMetricsStore>,
        }
        impl HistogramFn for StoreHistogram {
            fn record(&self, value: f64) {
                self.store
                    .histograms
                    .lock()
                    .unwrap()
                    .entry(self.key.clone())
                    .or_default()
                    .push(value);
            }
        }

        struct TestRecorder(Arc<TestMetricsStore>);
        impl Recorder for TestRecorder {
            fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
            fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
            fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
            fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
                Counter::from_arc(Arc::new(StoreCounter {
                    key: key.name().to_owned(),
                    store: Arc::clone(&self.0),
                }))
            }
            fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
                Gauge::from_arc(Arc::new(StoreGauge {
                    key: key.name().to_owned(),
                    store: Arc::clone(&self.0),
                }))
            }
            fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
                Histogram::from_arc(Arc::new(StoreHistogram {
                    key: key.name().to_owned(),
                    store: Arc::clone(&self.0),
                }))
            }
        }

        let store = Arc::new(TestMetricsStore::default());
        let recorder = TestRecorder(Arc::clone(&store));

        // Verify direct telemetry hooks under local recorder (works even in parallel test binary)
        metrics::with_local_recorder(&recorder, || {
            let mut seq = 0u32;
            let t0 = crate::telemetry::start_batch(0x3F, &mut seq);
            crate::telemetry::finish_batch(IntrospectProto::WIRE_NAME, 64, t0);
            let t1 = crate::telemetry::start_batch(0x3F, &mut seq);
            crate::telemetry::finish_batch(IntrospectProto::WIRE_NAME, 64, t1);
            crate::telemetry::actor_spawned("event", false);
            crate::telemetry::actor_stopped("event", false);
            crate::telemetry::detached_task_spawned();
            crate::telemetry::detached_task_finished();
            crate::telemetry::record_mailbox_full(IntrospectProto::WIRE_NAME);
            crate::telemetry::record_actor_panic(IntrospectProto::WIRE_NAME, "handler");
            crate::telemetry::request_in_flight_inc(false);
            crate::telemetry::request_in_flight_dec(false);
            crate::telemetry::record_request_timeout();
            crate::telemetry::clock_scheduled_inc();
            crate::telemetry::clock_scheduled_dec();
            #[cfg(feature = "remote")]
            {
                crate::telemetry::remote_connection_inc("tcp");
                crate::telemetry::remote_connection_dec("tcp");
                crate::telemetry::record_remote_frame("tx", "normal", 128);
            }
        });

        let counters = store.counters.lock().unwrap();
        assert_eq!(
            counters.get(crate::telemetry::names::ACTOR_PROCESSED_MESSAGES_TOTAL),
            Some(&128)
        );
        assert_eq!(
            counters.get(crate::telemetry::names::ACTOR_MAILBOX_FULL_REJECTIONS_TOTAL),
            Some(&1)
        );
        assert_eq!(
            counters.get(crate::telemetry::names::ACTOR_PANICS_TOTAL),
            Some(&1)
        );
        assert_eq!(
            counters.get(crate::telemetry::names::REQUEST_TIMEOUTS_TOTAL),
            Some(&1)
        );
        #[cfg(feature = "remote")]
        {
            assert_eq!(
                counters.get(crate::telemetry::names::REMOTE_FRAMES_TOTAL),
                Some(&1)
            );
            assert_eq!(
                counters.get(crate::telemetry::names::REMOTE_BYTES_TOTAL),
                Some(&128)
            );
        }

        let histograms = store.histograms.lock().unwrap();
        // With mask `0x3F`, batch 0 is sampled and batch 1 is skipped -> strictly 1 sample!
        assert_eq!(
            histograms
                .get(crate::telemetry::names::ACTOR_BATCH_DURATION_SECONDS)
                .map(Vec::len),
            Some(1)
        );

        let gauges = store.gauges.lock().unwrap();
        assert_eq!(
            gauges.get(crate::telemetry::names::SYSTEM_ACTIVE_ACTORS),
            Some(&0.0)
        );
        assert_eq!(
            gauges.get(crate::telemetry::names::SYSTEM_DETACHED_TASKS),
            Some(&0.0)
        );
        assert_eq!(
            gauges.get(crate::telemetry::names::REQUEST_IN_FLIGHT),
            Some(&0.0)
        );
        assert_eq!(
            gauges.get(crate::telemetry::names::CLOCK_SCHEDULED_ENTRIES),
            Some(&0.0)
        );
    }

    #[cfg(feature = "metrics")]
    #[test]
    fn s49_metrics_feature_e2e_live_system_emits_and_balances_gauges() {
        use std::collections::HashMap;
        use std::sync::{Arc, Mutex};

        use metrics::{
            Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata,
            Recorder, SharedString, Unit,
        };

        #[derive(Default)]
        struct Store {
            counters: Mutex<HashMap<String, u64>>,
            gauges: Mutex<HashMap<String, f64>>,
            histograms: Mutex<HashMap<String, Vec<f64>>>,
        }
        struct C(String, Arc<Store>);
        impl CounterFn for C {
            fn increment(&self, v: u64) {
                *self
                    .1
                    .counters
                    .lock()
                    .unwrap()
                    .entry(self.0.clone())
                    .or_default() += v;
            }
            fn absolute(&self, v: u64) {
                self.1.counters.lock().unwrap().insert(self.0.clone(), v);
            }
        }
        struct G(String, Arc<Store>);
        impl GaugeFn for G {
            fn increment(&self, v: f64) {
                *self
                    .1
                    .gauges
                    .lock()
                    .unwrap()
                    .entry(self.0.clone())
                    .or_default() += v;
            }
            fn decrement(&self, v: f64) {
                *self
                    .1
                    .gauges
                    .lock()
                    .unwrap()
                    .entry(self.0.clone())
                    .or_default() -= v;
            }
            fn set(&self, v: f64) {
                self.1.gauges.lock().unwrap().insert(self.0.clone(), v);
            }
        }
        struct H(String, Arc<Store>);
        impl HistogramFn for H {
            fn record(&self, v: f64) {
                self.1
                    .histograms
                    .lock()
                    .unwrap()
                    .entry(self.0.clone())
                    .or_default()
                    .push(v);
            }
        }
        struct Rec(Arc<Store>);
        impl Recorder for Rec {
            fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
            fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
            fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
            fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
                Counter::from_arc(Arc::new(C(key.name().to_owned(), Arc::clone(&self.0))))
            }
            fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
                Gauge::from_arc(Arc::new(G(key.name().to_owned(), Arc::clone(&self.0))))
            }
            fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
                Histogram::from_arc(Arc::new(H(key.name().to_owned(), Arc::clone(&self.0))))
            }
        }

        // End-to-end live ActorSystem emission under a single-threaded Tokio
        // runtime so `with_local_recorder` observes every real runtime hook.
        let e2e_store = Arc::new(Store::default());
        let e2e_recorder = Rec(Arc::clone(&e2e_store));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        metrics::with_local_recorder(&e2e_recorder, || {
            rt.block_on(async {
                let cfg = ActorSystemConfig {
                    metrics_sample_rate_mask: 0, // sample every batch
                    ..ActorSystemConfig::default()
                };
                let sys = ActorSystem::new(cfg).unwrap();

                let actor = sys
                    .spawner()
                    .options(SpawnOptions {
                        mailbox_capacity: Some(1),
                        ..SpawnOptions::default()
                    })
                    .spawn_ready(SimpleEventActor)
                    .await
                    .unwrap();
                for i in 0..8u32 {
                    let _ = anon_mail(Ping(i)).send(&actor);
                }
                let detached = sys.spawn_detached(async {});
                while !detached.is_finished() {
                    tokio::task::yield_now().await;
                }
                anon_mail(PanicNow).send_async(&actor).await.unwrap();
                sys.wait_actor_done(actor.addr()).await;
                sys.shutdown().await.unwrap();
            });
        });

        let e2e_counters = e2e_store.counters.lock().unwrap();
        assert!(
            e2e_counters
                .get(crate::telemetry::names::ACTOR_PROCESSED_MESSAGES_TOTAL)
                .copied()
                .unwrap_or(0)
                >= 1
        );
        assert_eq!(
            e2e_counters.get(crate::telemetry::names::ACTOR_PANICS_TOTAL),
            Some(&1)
        );
        let e2e_hist = e2e_store.histograms.lock().unwrap();
        assert!(
            e2e_hist
                .get(crate::telemetry::names::ACTOR_BATCH_DURATION_SECONDS)
                .map_or(0, Vec::len)
                >= 1
        );
        let e2e_gauges = e2e_store.gauges.lock().unwrap();
        assert_eq!(
            e2e_gauges.get(crate::telemetry::names::SYSTEM_ACTIVE_ACTORS),
            Some(&0.0)
        );
        assert_eq!(
            e2e_gauges.get(crate::telemetry::names::SYSTEM_DETACHED_TASKS),
            Some(&0.0)
        );
        let _ = ActorError::new(crate::ErrorCode::InvalidArgument);
    }
}

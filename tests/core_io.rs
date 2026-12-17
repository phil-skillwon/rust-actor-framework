#![cfg(all(feature = "macros", feature = "io"))]

use std::net::Ipv6Addr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use raf::io::{UdpConfig, UdpEndpoint, UdpEvent};
use raf::lockfree::{BlockingQueue, PushError};
use raf::prelude::*;

#[test]
fn blocking_queue_token_bulk_timeout_and_close_api() {
    let queue = BlockingQueue::<u64>::with_max_spins(0);
    let mut producer = queue.producer_token();
    let mut consumer = queue.consumer_token();

    assert!(queue.try_pop().is_none());
    assert!(queue.try_pop_with_token(&mut consumer).is_none());
    let mut out = Vec::new();
    assert_eq!(queue.try_pop_bulk(&mut out, 0), 0);

    queue.push(1).unwrap();
    assert_eq!(queue.size_approx(), 1);
    assert_eq!(queue.try_pop_with_token(&mut consumer), Some(1));

    queue.push_with_token(&mut producer, 2).unwrap();
    assert_eq!(queue.wait_pop_with_token(&mut consumer), Some(2));

    assert_eq!(queue.push_bulk_with_token(&mut producer, [3, 4, 5]), 3);
    assert_eq!(queue.try_pop_bulk(&mut out, 2), 2);
    assert_eq!(out, vec![3, 4]);
    out.clear();
    assert_eq!(
        queue.wait_pop_bulk_timeout(&mut out, 2, Duration::from_secs(1)),
        1
    );
    assert_eq!(out, vec![5]);

    assert_eq!(queue.push_bulk([6, 7]), 2);
    out.clear();
    assert_eq!(queue.wait_pop_bulk(&mut out, 2), 2);
    assert_eq!(out, vec![6, 7]);
    assert!(
        queue
            .wait_pop_timeout_with_token(&mut consumer, Duration::ZERO)
            .is_none()
    );
    assert!(queue.wait_pop_timeout(Duration::ZERO).is_none());

    queue.close();
    assert!(queue.is_closed());
    assert_eq!(queue.push(8), Err(PushError::Closed(8)));
    assert_eq!(
        queue.push_with_token(&mut producer, 8),
        Err(PushError::Closed(8))
    );
    assert_eq!(queue.push_bulk([8, 9]), 0);
    assert_eq!(queue.push_bulk_with_token(&mut producer, [8, 9]), 0);
    assert!(queue.try_pop().is_none());
    assert!(queue.try_pop_with_token(&mut consumer).is_none());
    assert_eq!(queue.try_pop_bulk(&mut out, 4), 0);
    assert!(queue.wait_pop_with_token(&mut consumer).is_none());
    assert!(
        queue
            .wait_pop_timeout_with_token(&mut consumer, Duration::ZERO)
            .is_none()
    );
}

#[derive(Clone, Debug)]
struct UdpEventMsg(UdpEvent);

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "raf.tests.core_io.udp")]
enum CoreUdpProto {
    Event(UdpEventMsg),
}

struct UdpLogActor(Arc<Mutex<Vec<UdpEvent>>>);

impl Actor for UdpLogActor {
    type Protocol = CoreUdpProto;
}

impl CoreUdpProtoHandler for UdpLogActor {
    fn handle_event(&mut self, _ctx: &mut Context<Self>, msg: UdpEventMsg) {
        self.0.lock().unwrap().push(msg.0);
    }
}

async fn wait_for_datagram(events: &Arc<Mutex<Vec<UdpEvent>>>, expected: &[u8]) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let found = events.lock().unwrap().iter().any(|event| {
                matches!(event, UdpEvent::Datagram { data, .. } if data.as_ref() == expected)
            });
            if found {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("UDP datagram was not received before timeout");
}

#[tokio::test]
async fn udp_ipv6_multicast_membership_and_direct_connect() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).unwrap();
    let server_events = Arc::new(Mutex::new(Vec::new()));
    let server_actor = sys
        .spawn_ready(UdpLogActor(Arc::clone(&server_events)))
        .await
        .unwrap();
    let server = UdpEndpoint::bind(
        &sys,
        "[::1]:0".parse().unwrap(),
        UdpConfig::default(),
        server_actor,
        UdpEventMsg,
    )
    .await
    .unwrap();

    let group = "ff02::1".parse::<Ipv6Addr>().unwrap();
    match server.join_multicast_v6(&group, 0) {
        Ok(()) => server.leave_multicast_v6(&group, 0).unwrap(),
        Err(_) if server.join_multicast_v6(&group, 1).is_ok() => {
            server.leave_multicast_v6(&group, 1).unwrap();
        }
        Err(err)
            if err
                .message
                .as_deref()
                .is_some_and(|m| m.contains("os error 19") || m.contains("No such device")) => {}
        Err(other) => panic!("unexpected join_multicast_v6 error: {other:?}"),
    }

    let client_events = Arc::new(Mutex::new(Vec::new()));
    let client_actor = sys
        .spawn_ready(UdpLogActor(Arc::clone(&client_events)))
        .await
        .unwrap();
    let client = UdpEndpoint::connect(
        &sys,
        "[::1]:0".parse().unwrap(),
        server.local_addr(),
        UdpConfig::default(),
        client_actor,
        UdpEventMsg,
    )
    .await
    .unwrap();
    assert_ne!(server.id(), client.id());
    assert_eq!(
        client.local_addr().ip(),
        "::1".parse::<std::net::IpAddr>().unwrap()
    );

    client.try_send(Bytes::from_static(b"core-udp-v6")).unwrap();
    wait_for_datagram(&server_events, b"core-udp-v6").await;

    server.close();
    client.close();
    assert!(server.is_closed());
    assert!(client.is_closed());
    assert_eq!(
        server.join_multicast_v6(&group, 0).unwrap_err().code,
        ErrorCode::RemoteLinkUnreachable
    );
    sys.shutdown().await.unwrap();
}

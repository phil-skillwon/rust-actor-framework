#![forbid(unsafe_code)]

//! Deferred asynchronous fulfillment by storing [`ResponsePromise<R>`] in actor
//! state (`examples/basics/05_promises_deferred.rs`, counterpart to CAF `promises.cpp`).
//!
//! Demonstrates:
//! - Marking a request variant `#[request(reply = BatchReceipt, deferred)]` so
//!   the handler receives ownership of `ResponsePromise<BatchReceipt>`.
//! - Parking multiple callers' promises inside a group-commit queue while the
//!   actor remains 100% responsive to other messages, then fulfilling the whole
//!   batch atomically once `batch_size` is reached or `FlushNow` arrives.
//!
//! Run with:
//! ```bash
//! cargo run --example basics_05_promises_deferred
//! ```

use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq)]
struct BatchReceipt {
    batch_epoch: u64,
    slot_in_batch: usize,
    payload_tag: String,
}

#[derive(Clone, Debug)]
struct AppendEntry {
    tag: String,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.promises_deferred")]
enum GroupCommitProto {
    #[request(reply = BatchReceipt, deferred)]
    Append(AppendEntry),
    FlushNow,
    #[request(reply = usize)]
    PendingLen(PendingQuery),
}

#[derive(Clone, Debug)]
struct PendingQuery;

struct GroupCommitConfig {
    batch_size: usize,
}

struct GroupCommitActor {
    batch_size: usize,
    epoch: u64,
    pending: Vec<(String, ResponsePromise<BatchReceipt>)>,
}

impl GroupCommitActor {
    #[inline]
    fn new(cfg: GroupCommitConfig) -> Self {
        let cap = cfg.batch_size.max(1);
        Self {
            batch_size: cap,
            epoch: 0,
            pending: Vec::with_capacity(cap),
        }
    }

    fn commit_pending(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        self.epoch += 1;
        let epoch = self.epoch;
        println!(
            "[group-commit] committing batch epoch #{epoch} ({} entries)",
            self.pending.len()
        );
        for (idx, (tag, promise)) in self.pending.drain(..).enumerate() {
            promise.deliver(BatchReceipt {
                batch_epoch: epoch,
                slot_in_batch: idx,
                payload_tag: tag,
            });
        }
    }
}

impl Actor for GroupCommitActor {
    type Protocol = GroupCommitProto;
}

impl GroupCommitProtoHandler for GroupCommitActor {
    fn handle_append(
        &mut self,
        _ctx: &mut Context<Self>,
        req: AppendEntry,
        promise: ResponsePromise<BatchReceipt>,
    ) {
        self.pending.push((req.tag, promise));
        if self.pending.len() >= self.batch_size {
            self.commit_pending();
        }
    }

    fn handle_flush_now(&mut self, _ctx: &mut Context<Self>) {
        self.commit_pending();
    }

    fn handle_pending_len(&mut self, _ctx: &mut Context<Self>, _req: PendingQuery) -> usize {
        self.pending.len()
    }
}

#[tokio::main]
async fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");
    let committer = sys
        .spawn_ready(GroupCommitActor::new(GroupCommitConfig { batch_size: 3 }))
        .await
        .expect("spawn GroupCommitActor");
    let client = sys.async_client();

    // Issue 2 appends (< batch_size=3): actor stays responsive while promises wait!
    let r1_fut = client
        .mail(AppendEntry {
            tag: "tx-A".to_owned(),
        })
        .request(&committer, Duration::from_secs(5));
    let r2_fut = client
        .mail(AppendEntry {
            tag: "tx-B".to_owned(),
        })
        .request(&committer, Duration::from_secs(5));

    let queued = client
        .mail(PendingQuery)
        .request(&committer, Duration::from_secs(5))
        .await
        .expect("query pending count");
    assert_eq!(queued, 2);

    // 3rd append triggers batch commit epoch #1 for all three waiters!
    let r3_fut = client
        .mail(AppendEntry {
            tag: "tx-C".to_owned(),
        })
        .request(&committer, Duration::from_secs(5));

    let (r1, r2, r3) = tokio::join!(r1_fut, r2_fut, r3_fut);
    assert_eq!(r1.unwrap().batch_epoch, 1);
    assert_eq!(r2.unwrap().slot_in_batch, 1);
    assert_eq!(r3.unwrap().payload_tag, "tx-C");

    // Partial tail entry committed via explicit `FlushNow` one-way trigger.
    let r4_fut = client
        .mail(AppendEntry {
            tag: "tx-tail".to_owned(),
        })
        .request(&committer, Duration::from_secs(5));
    client
        .mail(GroupCommitProto::FlushNow)
        .send(&committer)
        .unwrap();
    let r4 = r4_fut.await.expect("flushed tail entry");
    assert_eq!(r4.batch_epoch, 2);
    println!(
        "[main] deferred group-commit receipts verified up to epoch #{}",
        r4.batch_epoch
    );

    sys.shutdown().await.expect("graceful shutdown");
}

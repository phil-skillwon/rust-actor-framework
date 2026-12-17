#![forbid(unsafe_code)]

//! Sharded [`AsyncClient`] and external event-loop gateway [`ActorCompanion<P>`]
//! bridging a `!Send` `Rc<RefCell<...>>` state inside [`tokio::task::LocalSet`]
//! (`examples/basics/10_async_client_and_companion.rs`).
//!
//! Demonstrates:
//! - Why RAF keeps core `Actor` `Send` with zero dual-trait bloat: `!Send` UI,
//!   DOM, or single-threaded FFI objects simply own an `ActorCompanion<P>` inside
//!   a `tokio::task::LocalSet` while exposing a standard thread-safe
//!   `ActorRef<P>` (`Clone + Send + Sync + 'static`) to the entire `ActorSystem`!
//! - Handling one-way updates, deferred request-response (`ResponsePromise`), and
//!   `CompanionEvent::WatchedDown` notifications inside `LocalSet::run_until`.
//!
//! Run with:
//! ```bash
//! cargo run --example basics_10_async_client_and_companion
//! ```

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use raf::prelude::*;
use tokio::task::LocalSet;

#[derive(Clone, Debug)]
struct AppendWidgetText(String);

#[derive(Clone, Debug)]
struct QueryRenderedView;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.companion_ui")]
enum UiCompanionProto {
    Append(AppendWidgetText),
    #[request(reply = String)]
    Render(QueryRenderedView),
}

/// Intentionally `!Send` + `!Sync` state backed by `Rc<RefCell<...>>`.
struct NonSendUiDocument {
    title: String,
    lines: Vec<String>,
    helper_exited: bool,
}

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.companion_helper")]
enum HelperProto {
    Finish,
}

struct ShortLivedHelper;

impl Actor for ShortLivedHelper {
    type Protocol = HelperProto;
}

impl HelperProtoHandler for ShortLivedHelper {
    fn handle_finish(&mut self, ctx: &mut Context<Self>) {
        ctx.quit(ExitReason::Normal);
    }
}

#[tokio::main]
async fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");

    // 1. Spawn an `ActorCompanion<UiCompanionProto>` with a bounded ring mailbox (64).
    let (ui_ref, mut companion) = sys
        .spawn_companion::<UiCompanionProto>(Some(64))
        .expect("spawn ActorCompanion");

    // Spawn a normal multi-threaded background actor monitored by the companion!
    let helper = sys
        .spawn_ready(ShortLivedHelper)
        .await
        .expect("spawn ShortLivedHelper");
    let _mon_id = companion.monitor(&helper);

    // 2. Producer task running on Tokio's multi-threaded pool talking to `ui_ref`
    //    via sharded `AsyncClient` (`ui_ref` is `Send + Sync + 'static`!).
    let client = sys.async_client();
    let ui_for_worker = ui_ref.clone();
    let producer = tokio::spawn(async move {
        client
            .mail(AppendWidgetText("header: RAF Companion".to_owned()))
            .send(&ui_for_worker)
            .unwrap();
        client
            .mail(AppendWidgetText("status: LocalSet !Send active".to_owned()))
            .send(&ui_for_worker)
            .unwrap();
        client.mail(HelperProto::Finish).send(&helper).unwrap();

        client
            .mail(QueryRenderedView)
            .request(&ui_for_worker, Duration::from_secs(5))
            .await
            .expect("render snapshot from LocalSet companion")
    });

    // 3. Drive `companion.next().await` inside a `LocalSet` holding `!Send` `Rc<RefCell<...>>`!
    let local = LocalSet::new();
    local
        .run_until(async move {
            let doc = Rc::new(RefCell::new(NonSendUiDocument {
                title: "MainWindow".to_owned(),
                lines: Vec::new(),
                helper_exited: false,
            }));

            let doc_loop = Rc::clone(&doc);
            let local_driver = tokio::task::spawn_local(async move {
                let mut rendered_once = false;
                while !(rendered_once && doc_loop.borrow().helper_exited) {
                    let Some(event) = companion.next().await else {
                        break;
                    };
                    match event {
                        CompanionEvent::Message { msg, .. } => match msg {
                            UiCompanionProtoBlockingMessage::Append(item) => {
                                doc_loop.borrow_mut().lines.push(item.0);
                            }
                            UiCompanionProtoBlockingMessage::Render(_req, promise) => {
                                let borrowed = doc_loop.borrow();
                                let view =
                                    format!("[{}] {}", borrowed.title, borrowed.lines.join(" | "));
                                promise.deliver(view);
                                rendered_once = true;
                            }
                        },
                        CompanionEvent::WatchedDown(down) => {
                            assert_eq!(down.reason, ExitReason::Normal);
                            doc_loop.borrow_mut().helper_exited = true;
                        }
                        CompanionEvent::Stop(_) => break,
                    }
                }
                companion.close(ExitReason::Normal);
            });

            local_driver.await.expect("local companion loop finished");
            assert!(doc.borrow().helper_exited);
            assert_eq!(doc.borrow().lines.len(), 2);
        })
        .await;

    let view = producer.await.expect("producer task joined");
    println!("[main] rendered view from !Send LocalSet companion: {view}");
    assert_eq!(
        view,
        "[MainWindow] header: RAF Companion | status: LocalSet !Send active"
    );
    drop(ui_ref);

    sys.shutdown().await.expect("graceful shutdown");
}

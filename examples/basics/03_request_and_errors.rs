#![forbid(unsafe_code)]

//! Domain `Result<T, E>` business errors vs framework [`RequestError`] branches
//! (`examples/basics/03_request_and_errors.rs`).
//!
//! Demonstrates:
//! - Returning typed business errors (`Result<i64, MathError>`) cleanly inside a
//!   normal reply (`Ok(Err(MathError::DivisionByZero))`).
//! - Framework-level request failures:
//!   - [`RequestError::Failed`] via `ResponsePromise::fail(ActorError)`
//!   - [`RequestError::Timeout`] when a deadline expires before fulfillment
//!   - [`RequestError::ReceiverDown`] when requesting a stopped actor.
//!
//! Run with:
//! ```bash
//! cargo run --example basics_03_request_and_errors
//! ```

use std::time::Duration;

use raf::prelude::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MathError {
    DivisionByZero,
    Overflow,
}

#[derive(Clone, Debug)]
struct CheckedDiv {
    dividend: i64,
    divisor: i64,
}

#[derive(Clone, Debug)]
struct AdminOp {
    token: &'static str,
}

#[derive(Clone, Debug)]
struct NeverCompletes;

#[derive(Protocol, Clone, Debug)]
#[protocol(name = "example.basics.request_errors")]
enum DividerProto {
    #[request(reply = Result<i64, MathError>)]
    Divide(CheckedDiv),
    #[request(reply = &'static str, deferred)]
    Authorize(AdminOp),
    #[request(reply = (), deferred)]
    Stall(NeverCompletes),
}

struct DividerConfig {
    admin_token: &'static str,
}

struct DividerActor {
    admin_token: &'static str,
    parked_stalls: Vec<ResponsePromise<()>>,
}

impl DividerActor {
    #[inline]
    const fn new(cfg: DividerConfig) -> Self {
        Self {
            admin_token: cfg.admin_token,
            parked_stalls: Vec::new(),
        }
    }
}

impl Actor for DividerActor {
    type Protocol = DividerProto;
}

impl DividerProtoHandler for DividerActor {
    fn handle_divide(
        &mut self,
        _ctx: &mut Context<Self>,
        req: CheckedDiv,
    ) -> Result<i64, MathError> {
        if req.divisor == 0 {
            return Err(MathError::DivisionByZero);
        }
        req.dividend
            .checked_div(req.divisor)
            .ok_or(MathError::Overflow)
    }

    fn handle_authorize(
        &mut self,
        _ctx: &mut Context<Self>,
        req: AdminOp,
        promise: ResponsePromise<&'static str>,
    ) {
        if req.token == self.admin_token {
            promise.deliver("authorized");
        } else {
            promise.fail(ActorError::custom_with_message(
                1001,
                403,
                "invalid admin token",
            ));
        }
    }

    fn handle_stall(
        &mut self,
        _ctx: &mut Context<Self>,
        _req: NeverCompletes,
        promise: ResponsePromise<()>,
    ) {
        // Hold promise alive without answering so caller observes `RequestError::Timeout`
        // (dropping it immediately would instead produce `RequestError::BrokenPromise`).
        self.parked_stalls.push(promise);
    }
}

#[tokio::main]
async fn main() {
    let sys = ActorSystem::new(ActorSystemConfig::default()).expect("create ActorSystem");
    let divider = sys
        .spawn_ready(DividerActor::new(DividerConfig {
            admin_token: "raf-secret",
        }))
        .await
        .expect("spawn DividerActor");
    let client = sys.async_client();

    // 1. Normal business success & domain error (`Ok(Ok(_))` vs `Ok(Err(_))`).
    let quotient = client
        .mail(CheckedDiv {
            dividend: 84,
            divisor: 2,
        })
        .request(&divider, Duration::from_secs(2))
        .await
        .expect("transport succeeded");
    assert_eq!(quotient, Ok(42));

    let div_zero = client
        .mail(CheckedDiv {
            dividend: 84,
            divisor: 0,
        })
        .request(&divider, Duration::from_secs(2))
        .await
        .expect("transport succeeded with domain error");
    assert_eq!(div_zero, Err(MathError::DivisionByZero));
    println!("[main] domain error cleanly returned: {div_zero:?}");

    // 2. Explicit `ResponsePromise::fail` -> `Err(RequestError::Failed(ActorError))`.
    let auth_err = client
        .mail(AdminOp { token: "wrong" })
        .request(&divider, Duration::from_secs(2))
        .await
        .expect_err("expected unauthorized failure");
    assert_eq!(
        auth_err.error_code(),
        ErrorCode::Custom {
            domain: 1001,
            code: 403
        }
    );
    println!("[main] explicit promise failure: {auth_err}");

    // 3. Request deadline expiration -> `Err(RequestError::Timeout)`.
    let timeout_err = client
        .mail(NeverCompletes)
        .request(&divider, Duration::from_millis(25))
        .await
        .expect_err("expected request timeout");
    assert_eq!(timeout_err, RequestError::Timeout);
    println!("[main] deadline expiry observed: {timeout_err}");

    // 4. Stopping the actor -> subsequent requests observe `RequestError::ReceiverDown`.
    let mon = client.monitor(&divider);
    divider.kill();
    let _ = client.wait_down(mon).await.expect("divider terminated");

    let down_err = client
        .mail(CheckedDiv {
            dividend: 10,
            divisor: 2,
        })
        .request(&divider, Duration::from_secs(2))
        .await
        .expect_err("expected ReceiverDown");
    assert_eq!(down_err, RequestError::ReceiverDown);
    println!("[main] post-stop request rejected with: {down_err}");

    sys.shutdown().await.expect("graceful shutdown");
}

//! Pillar 2 — Async Cancellation Safety & Protocol I/O Stress.
//!
//! Uses a zero-dep `CancelAfterPolls<F>` wrapper to drop critical async futures after every
//! single poll `0..N` and assert zero leaked leases, waiters, pending maps, or poisoned locks.
//! Also exercises `adb::serve_bridge` against split-chunk / EOF / short-read streams via
//! `tokio_test::io::Builder`.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use axum::http::{Method, StatusCode};
use serde_json::json;
use tower::ServiceExt as _;

use farm::adb;
use farm::hub::api;
use farm::hub::identity::Kind;
use farm::proto::{DeviceCapabilities, LeaseRequest, StreamKind};

use crate::common::{
    BASE_TS, android_device, in_memory_hub, loopback_peer, make_json_req, register_fake_agent, test_hub_config,
    test_principal,
};

/// Polls `inner` at most `max_polls` times, then drops it without completing.
struct CancelAfterPolls<F> {
    inner: Pin<Box<F>>,
    polls: usize,
    max_polls: usize,
}

impl<F: Future> CancelAfterPolls<F> {
    fn new(fut: F, max_polls: usize) -> Self {
        Self {
            inner: Box::pin(fut),
            polls: 0,
            max_polls,
        }
    }
}

impl<F: Future> Future for CancelAfterPolls<F> {
    type Output = Option<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.polls >= self.max_polls {
            return Poll::Ready(None);
        }
        self.polls += 1;
        match self.inner.as_mut().poll(cx) {
            Poll::Ready(out) => Poll::Ready(Some(out)),
            Poll::Pending => {
                if self.polls >= self.max_polls {
                    Poll::Ready(None)
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }
        }
    }
}

#[tokio::test]
async fn cancel_create_lease_mid_prepare_cleans_up_at_every_poll() {
    for max_polls in 0..12 {
        let (hub, _clock) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;
        let _rx = register_fake_agent(
            &hub,
            "agent-1",
            vec![android_device("CANCEL01", "Pixel 9", "15")],
            Vec::new(),
            DeviceCapabilities::default(),
        )
        .await;
        // Agent deliberately does NOT send LeaseReady so the handler blocks in prepare.
        let app = api::router(hub.clone());
        let req = make_json_req(
            Method::POST,
            "/v1/leases",
            loopback_peer(),
            false,
            &json!({ "platform": "android" }),
        );
        let outcome = CancelAfterPolls::new(app.oneshot(req), max_polls).await;
        assert!(outcome.is_none(), "expected cancellation at poll {max_polls}");

        // Let PrepareGuard's spawned SQLite cleanup task finish.
        let mut active = 1i64;
        for _ in 0..50 {
            active = sqlx::query_scalar("SELECT COUNT(*) FROM leases WHERE ended_at IS NULL")
                .fetch_one(&hub.db)
                .await
                .unwrap();
            if active == 0 && hub.pending_ready.lock().await.is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        assert_eq!(active, 0, "leaked active lease when cancelled at poll {max_polls}");
        assert!(
            hub.pending_ready.lock().await.is_empty(),
            "leaked pending_ready entry at poll {max_polls}"
        );
        // Every hub mutex must be cleanly acquirable via try_lock (no stuck guards).
        assert!(hub.alloc_lock.try_lock().is_ok());
        assert!(hub.waiters.try_lock().is_ok());
        assert!(hub.pending_ready.try_lock().is_ok());
        assert!(hub.pending_streams.try_lock().is_ok());
        assert!(hub.devices.try_write().is_ok());
    }
}

#[tokio::test]
async fn cancel_queued_allocate_waiter_leaves_zero_leaks_and_zero_zombies() {
    for max_polls in 0..10 {
        let (hub, _clock) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;
        let _rx = register_fake_agent(
            &hub,
            "agent-1",
            vec![android_device("QUEUE01", "Pixel 9", "15")],
            Vec::new(),
            DeviceCapabilities::default(),
        )
        .await;
        let alice = test_principal("alice@example.com", Kind::User, false);
        let bob = test_principal("bob@example.com", Kind::User, false);

        // Alice holds the only device so Bob must queue.
        let holder_lease = hub.allocate(&alice, LeaseRequest::default()).await.ok().unwrap();

        let wait_req = LeaseRequest {
            wait: Some(60),
            ..LeaseRequest::default()
        };
        let outcome = CancelAfterPolls::new(hub.allocate(&bob, wait_req), max_polls).await;
        assert!(outcome.is_none());

        // Let WaiterGuard's spawned cleanup run.
        for _ in 0..50 {
            if hub.queue_len().await == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }

        assert_eq!(
            hub.queue_len().await,
            0,
            "zombie waiter leaked in hub.waiters at poll {max_polls}"
        );

        // Now Alice releases; Bob's cancelled waiter must NOT steal a lease.
        hub.end_lease(&holder_lease, "released", Some(&alice), false)
            .await
            .unwrap();
        let active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM leases WHERE ended_at IS NULL")
            .fetch_one(&hub.db)
            .await
            .unwrap();
        assert_eq!(active, 0, "cancelled waiter leaked an active lease at poll {max_polls}");
    }
}

#[tokio::test]
async fn cancel_queued_waiter_after_dispatch_send_does_not_leak_lease() {
    // Reproduces the subtle race where `dispatch_waiters` sends `lease_id` into `w.tx`
    // (returning Ok) and the caller drops `allocate()` before polling `rx` again.
    let (hub, _clock) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;
    let _rx = register_fake_agent(
        &hub,
        "agent-1",
        vec![android_device("RACE01", "Pixel 9", "15")],
        Vec::new(),
        DeviceCapabilities::default(),
    )
    .await;
    let alice = test_principal("alice@example.com", Kind::User, false);
    let bob = test_principal("bob@example.com", Kind::User, false);

    let holder = hub.allocate(&alice, LeaseRequest::default()).await.ok().unwrap();
    let mut bob_fut = Box::pin(hub.allocate(
        &bob,
        LeaseRequest {
            wait: Some(60),
            ..LeaseRequest::default()
        },
    ));

    // Poll Bob until queued in `hub.waiters` (yielding briefly so SQLx pool threads complete).
    let waker = futures_util::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    for _ in 0..50 {
        if hub.queue_len().await == 1 {
            break;
        }
        assert!(bob_fut.as_mut().poll(&mut cx).is_pending());
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    assert_eq!(hub.queue_len().await, 1);

    // Alice releases -> dispatch_waiters allocates a lease and sends its id into Bob's oneshot.
    hub.end_lease(&holder, "released", Some(&alice), false).await.unwrap();
    // Now drop Bob's future WITHOUT ever polling it again!
    drop(bob_fut);

    for _ in 0..20 {
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }

    // The unread lease must be cleaned up rather than leaking until TTL expiry!
    let active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM leases WHERE ended_at IS NULL")
        .fetch_one(&hub.db)
        .await
        .unwrap();
    assert_eq!(active, 0, "unread dispatched lease leaked when waiter dropped");
    assert_eq!(hub.queue_len().await, 0);
}

#[tokio::test]
async fn cancel_open_stream_removes_pending_entry_at_every_poll() {
    for max_polls in 0..8 {
        let (hub, _clock) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;
        let _rx = register_fake_agent(
            &hub,
            "agent-1",
            vec![android_device("STRM01", "Pixel 9", "15")],
            Vec::new(),
            DeviceCapabilities::default(),
        )
        .await;

        let res = CancelAfterPolls::new(hub.open_stream("android-STRM01", StreamKind::Screenshot), max_polls).await;
        assert!(res.is_none());

        for _ in 0..8 {
            tokio::task::yield_now().await;
        }

        assert!(
            hub.pending_streams.lock().await.is_empty(),
            "leaked pending_streams entry when cancelled at poll {max_polls}"
        );
    }
}

#[tokio::test]
async fn adb_serve_bridge_handles_fragmented_and_eof_streams_cleanly() {
    // 1. Immediate EOF -> returns Err without panicking.
    let io_eof = tokio_test::io::Builder::new().build();
    assert!(adb::serve_bridge(io_eof, "TEST01".into()).await.is_err());

    // 2. Fragmented non-CNXN packet split byte-by-byte across reads -> clean error.
    let bad_pkt = adb::encode(0x4e45_504f, 1, 0, b"shell:id\0");
    let mut b = tokio_test::io::Builder::new();
    for chunk in bad_pkt.chunks(3) {
        b.read(chunk);
    }
    let io_frag = b.build();
    let err = adb::serve_bridge(io_frag, "TEST01".into()).await.unwrap_err();
    assert!(err.to_string().contains("CNXN"), "unexpected error: {err}");

    // 3. Truncated 10-byte header followed by EOF -> clean error, no hang.
    let io_trunc = tokio_test::io::Builder::new().read(&bad_pkt[..10]).build();
    assert!(adb::serve_bridge(io_trunc, "TEST01".into()).await.is_err());
}

#[tokio::test]
async fn cancel_http_get_leaves_hub_healthy() {
    let (hub, _clock) = in_memory_hub(test_hub_config(":memory:".into()), BASE_TS).await;
    for max_polls in 0..4 {
        let app = api::router(hub.clone());
        let req = crate::common::make_req(Method::GET, "/v1/devices", loopback_peer(), false);
        let _ = CancelAfterPolls::new(app.oneshot(req), max_polls).await;
    }
    let app = api::router(hub.clone());
    let resp = app
        .oneshot(crate::common::make_req(Method::GET, "/healthz", loopback_peer(), false))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

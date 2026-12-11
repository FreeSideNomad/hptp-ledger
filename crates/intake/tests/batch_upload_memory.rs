//! A 1,000,000-line upload streams in bounded memory (batch intake spec, "Testing: Upload").
//! Its own test binary: it installs a counting global allocator.
mod support;

use axum::body::Body;
use axum::http::StatusCode;
use bytes::Bytes;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use support::at;
use support::batch::{app, line, put};
use uuid::Uuid;

struct Counting;
static NOW: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            let now = NOW.fetch_add(l.size(), Ordering::Relaxed) + l.size();
            PEAK.fetch_max(now, Ordering::Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
        NOW.fetch_sub(l.size(), Ordering::Relaxed);
    }
}

#[global_allocator]
static A: Counting = Counting;

const MIB: usize = 1024 * 1024;

#[tokio::test]
async fn a_million_lines_stream_in_bounded_memory() {
    let db = support::start().await;
    at(&db.client, "2027-01-01T10:00").await;
    let (app, _) = app(&db.url).await;
    // about 250 bytes a line: a 250 MB body, padded with JSON whitespace
    let pad = " ".repeat(120);
    let body = futures::stream::iter((0..1000).map(move |k| {
        let mut s = String::with_capacity(1000 * 260);
        for i in 0..1000 {
            let n = (k * 1000 + i) as i64;
            let l = line(
                Uuid::now_v7(),
                n % 5000 + 1,
                "deposit",
                "1.00",
                "2027-01-01",
            );
            s.push_str(&l.replacen('{', &format!("{{{pad}"), 1));
            s.push('\n');
        }
        Ok::<_, std::io::Error>(Bytes::from(s))
    }));
    let base = NOW.load(Ordering::Relaxed);
    PEAK.store(base, Ordering::Relaxed);
    let (status, _, body) = put(&app, Uuid::now_v7(), Body::from_stream(body)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["lines"], 1_000_000);
    let grew = PEAK.load(Ordering::Relaxed) - base;
    // the txn_id set (about 40 MB at most) and buffers; never the 250 MB body
    assert!(
        grew < 100 * MIB,
        "the upload grew the heap by {} MiB",
        grew / MIB
    );
}

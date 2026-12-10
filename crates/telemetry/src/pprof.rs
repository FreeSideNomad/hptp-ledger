//! `GET /debug/pprof/profile?seconds=N`: a CPU profile of the whole process for N seconds
//! (1 to [`MAX_SECONDS`]), as a flame graph (SVG). Behind the `pprof` cargo feature, and served
//! Diagnostic-only and opt-in: pprof-rs unwinds the stack inside the SIGPROF handler, which has a
//! known deadlock risk. The guard is built with the blocklist pprof-rs's README recommends
//! (libc, libgcc, pthread, vdso), which lowers it; do not enable `PPROF=1` on a production path.
//! Served only when `PPROF=1` (read once, by `install_on`, into the `enabled` flag of [`router`]).
use axum::Router;
use axum::extract::Query;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use std::collections::HashMap;

/// The longest profile a request may ask for.
pub const MAX_SECONDS: u64 = 120;
/// Used when `seconds` is absent.
pub const DEFAULT_SECONDS: u64 = 10;
/// Samples per second: a prime-ish rate avoids locking step with periodic work.
pub const FREQUENCY_HZ: i32 = 99;

/// `PPROF` as the binaries read it: only `1` enables the endpoint.
pub fn pprof_enabled(value: Option<&str>) -> bool {
    value == Some("1")
}

/// The router for the profile route: with `enabled` false it has no routes, so every path is a 404.
pub fn router(enabled: bool) -> Router {
    if enabled {
        Router::new().route("/debug/pprof/profile", get(profile))
    } else {
        Router::new()
    }
}

async fn profile(Query(q): Query<HashMap<String, String>>) -> Response {
    let seconds = q
        .get("seconds")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(DEFAULT_SECONDS)
        .clamp(1, MAX_SECONDS);
    // The guard samples with signals and the wait is a plain sleep: keep both off the runtime.
    let svg = tokio::task::spawn_blocking(move || -> Result<Vec<u8>, (StatusCode, String)> {
        let guard = pprof::ProfilerGuardBuilder::default()
            .frequency(FREQUENCY_HZ)
            .blocklist(&["libc", "libgcc", "pthread", "vdso"])
            .build()
            // Only one profiler may run at a time: a failure here is a conflict.
            .map_err(|e| (StatusCode::CONFLICT, format!("start profiler: {e}")))?;
        std::thread::sleep(std::time::Duration::from_secs(seconds));
        let report = guard.report().build().map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("build report: {e}"),
            )
        })?;
        let mut svg = Vec::new();
        report.flamegraph(&mut svg).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("render flame graph: {e}"),
            )
        })?;
        Ok(svg)
    })
    .await;
    match svg {
        Ok(Ok(svg)) => ([(header::CONTENT_TYPE, "image/svg+xml")], svg).into_response(),
        Ok(Err(e)) => e.into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("profile task: {e}"),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    async fn get_path(app: Router, path: &str) -> Response {
        app.oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    #[test]
    fn only_one_enables() {
        assert!(pprof_enabled(Some("1")));
        for v in [None, Some(""), Some("0"), Some("true"), Some("11")] {
            assert!(!pprof_enabled(v), "{v:?}");
        }
    }

    #[tokio::test]
    async fn without_the_flag_the_route_is_404() {
        let res = get_path(router(false), "/debug/pprof/profile?seconds=1").await;
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn with_the_flag_a_one_second_profile_is_a_non_empty_svg() {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let busy = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let mut x = 1u64;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    x = std::hint::black_box(x.wrapping_mul(6364136223846793005).wrapping_add(1));
                }
                x
            })
        };
        let res = get_path(router(true), "/debug/pprof/profile?seconds=1").await;
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        busy.join().unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers()[header::CONTENT_TYPE], "image/svg+xml");
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(
            String::from_utf8_lossy(&body).contains("<svg"),
            "not an SVG"
        );
    }
}

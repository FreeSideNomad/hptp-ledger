//! Flame graphs (profiling spec, "CPU flame graphs"): once the profiled window opens, for each
//! role of `[profiling].cpu_roles`, `GET http://<instance>/debug/pprof/profile?seconds=<n>` on
//! one container of the role ([`Targets`]). Each answer is kept on the run's profiler and saved
//! as `flame-<role>-<host>.svg` in the run's folder with the report ([`Flame::file`]).
//!
//! A `404` is "off": the image was built without the `pprof` feature, or `PPROF` is not `1`.
//! A `409` is not taken either: another profile was running in that process.

use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use super::Profiler;

/// How a role's flame graph went.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "status", content = "why")]
pub enum Outcome {
    Taken,
    /// Not taken, and why (`404`, `409`, the window never opened, host mode).
    Off(String),
    /// Asked, and failed.
    Failed(String),
}

/// A role's flame graph.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Flame {
    pub role: String,
    /// The container's hostname, when one was chosen.
    pub host: Option<String>,
    #[serde(flatten)]
    pub outcome: Outcome,
    /// The SVG, when taken (written to the run's folder, not into `profile.json`).
    #[serde(skip)]
    pub svg: Vec<u8>,
}

impl Flame {
    pub fn off(role: &str, host: Option<String>, why: impl Into<String>) -> Flame {
        Flame {
            role: role.into(),
            host,
            outcome: Outcome::Off(why.into()),
            svg: vec![],
        }
    }

    /// `flame-<role>-<host>.svg`, when taken.
    pub fn file(&self) -> Option<String> {
        (self.outcome == Outcome::Taken).then(|| {
            format!(
                "flame-{}-{}.svg",
                self.role,
                self.host.as_deref().unwrap_or("unknown")
            )
        })
    }
}

/// Where a role's profile is asked for: one of its containers' hostname and metrics base URL
/// (`http://<address>:9100`), or why none can be.
pub trait Targets: Send + Sync {
    fn target<'a>(&'a self, role: &'a str) -> BoxFuture<'a, Result<(String, String), String>>;
}

/// One role's profile of `seconds` from `base` (`http://<instance>`).
pub async fn fetch(
    http: &reqwest::Client,
    role: &str,
    host: &str,
    base: &str,
    seconds: u32,
) -> Flame {
    let url = format!(
        "{}/debug/pprof/profile?seconds={seconds}",
        base.trim_end_matches('/')
    );
    let host = Some(host.to_string());
    let r = match http
        .get(&url)
        .timeout(Duration::from_secs(u64::from(seconds) + 30))
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            return Flame {
                role: role.into(),
                host,
                outcome: Outcome::Failed(format!("GET {url}: {e}")),
                svg: vec![],
            };
        }
    };
    match r.status().as_u16() {
        200 => match r.bytes().await {
            Ok(svg) if !svg.is_empty() => Flame {
                role: role.into(),
                host,
                outcome: Outcome::Taken,
                svg: svg.to_vec(),
            },
            Ok(_) => Flame {
                role: role.into(),
                host,
                outcome: Outcome::Failed("an empty answer".into()),
                svg: vec![],
            },
            Err(e) => Flame {
                role: role.into(),
                host,
                outcome: Outcome::Failed(format!("reading the answer: {e}")),
                svg: vec![],
            },
        },
        404 => Flame::off(
            role,
            host,
            "404: no profile route (an image without the pprof feature, or PPROF is not 1)",
        ),
        409 => Flame::off(
            role,
            host,
            "409: not taken, another profile was running in the process",
        ),
        s => {
            let text = r.text().await.unwrap_or_default();
            Flame {
                role: role.into(),
                host,
                outcome: Outcome::Failed(format!("{s}: {}", text.trim())),
                svg: vec![],
            }
        }
    }
}

/// Each of `roles`' profile, asked together.
pub async fn fetch_all(targets: &dyn Targets, roles: &[String], seconds: u32) -> Vec<Flame> {
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(2))
        .build()
        .expect("an HTTP client");
    let http = &http;
    futures::future::join_all(roles.iter().map(|role| async move {
        match targets.target(role).await {
            Ok((host, base)) => fetch(http, role, &host, &base, seconds).await,
            Err(why) => Flame::off(role, None, why),
        }
    }))
    .await
}

/// Waits for the window to open (`open()`, polled each second), then takes every role's
/// profile into `profiler`. Stopped first (`stop`), each role not yet answered is off.
pub async fn run(
    targets: Arc<dyn Targets>,
    roles: Vec<String>,
    seconds: u32,
    open: impl Fn() -> bool + Send,
    profiler: Arc<Profiler>,
    mut stop: watch::Receiver<bool>,
) {
    if roles.is_empty() {
        return;
    }
    loop {
        if *stop.borrow() {
            for r in &roles {
                profiler.add_flame(Flame::off(r, None, "not taken: the window never opened"));
            }
            return;
        }
        if open() {
            break;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            _ = stop.changed() => {}
        }
    }
    tokio::select! {
        flames = fetch_all(targets.as_ref(), &roles, seconds) => {
            for f in flames {
                profiler.add_flame(f);
            }
        }
        _ = async { while !*stop.borrow_and_update() { if stop.changed().await.is_err() { break; } } } => {
            for r in &roles {
                profiler.add_flame(Flame::off(
                    r,
                    None,
                    "not taken: the run ended before the profile came back",
                ));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::StatusCode;
    use axum::routing::get;

    /// A fake metrics listener: `/debug/pprof/profile` answers `status` (an SVG on 200).
    async fn endpoint(status: StatusCode) -> String {
        let app = Router::new().route(
            "/debug/pprof/profile",
            get(move || async move {
                let body = if status == StatusCode::OK {
                    "<svg>flame</svg>"
                } else {
                    ""
                };
                (status, body)
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await });
        format!("http://{addr}")
    }

    struct At(Vec<(String, String)>);

    impl Targets for At {
        fn target<'a>(&'a self, role: &'a str) -> BoxFuture<'a, Result<(String, String), String>> {
            let t = self
                .0
                .iter()
                .find(|(r, _)| r == role)
                .map(|(_, base)| (format!("{role}-host"), base.clone()))
                .ok_or_else(|| format!("no container for {role}"));
            Box::pin(async move { t })
        }
    }

    #[tokio::test]
    async fn a_taken_profile_is_kept_and_a_404_is_off() {
        let ok = endpoint(StatusCode::OK).await;
        let missing = endpoint(StatusCode::NOT_FOUND).await;
        let busy = endpoint(StatusCode::CONFLICT).await;
        let targets = At(vec![
            ("api".into(), ok),
            ("batch-worker".into(), missing),
            ("gl".into(), busy),
        ]);
        let roles: Vec<String> = ["api", "batch-worker", "gl", "recon"]
            .map(String::from)
            .to_vec();
        let f = fetch_all(&targets, &roles, 1).await;
        assert_eq!(f[0].outcome, Outcome::Taken);
        assert_eq!(f[0].svg, b"<svg>flame</svg>");
        assert_eq!(f[0].file().as_deref(), Some("flame-api-api-host.svg"));
        assert!(matches!(&f[1].outcome, Outcome::Off(w) if w.starts_with("404")));
        assert_eq!(f[1].file(), None);
        assert!(matches!(&f[2].outcome, Outcome::Off(w) if w.starts_with("409")));
        assert!(matches!(&f[3].outcome, Outcome::Off(w) if w.contains("no container")));
    }

    #[tokio::test]
    async fn a_window_never_opened_takes_none() {
        let profiler = Arc::new(Profiler::default());
        let (tx, rx) = watch::channel(false);
        let t = tokio::spawn(run(
            Arc::new(At(vec![])),
            vec!["api".into()],
            1,
            || false,
            profiler.clone(),
            rx,
        ));
        tokio::time::sleep(Duration::from_millis(50)).await;
        tx.send(true).unwrap();
        t.await.unwrap();
        let f = profiler.flames();
        assert_eq!(f.len(), 1);
        assert!(matches!(&f[0].outcome, Outcome::Off(w) if w.contains("never opened")));
    }
}

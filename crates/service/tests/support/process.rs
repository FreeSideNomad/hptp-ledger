//! A role of `hptp-ledger` as a child process: its ports from its `listening` lines, its
//! stderr, its health, and its end. Dropping it kills it.
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The operator token every child gets: 32 visible characters.
pub const OPERATOR_TOKEN: &str = "test-operator-token-0123456789ab";

/// How long [`Proc::addr`] waits for a `listening` line.
pub const LISTENING_WITHIN: Duration = Duration::from_secs(30);

pub struct Proc {
    role: String,
    child: Child,
    addrs: Arc<Mutex<HashMap<String, SocketAddr>>>,
    /// A `listening` line that did not parse, for [`Proc::addr`] to report.
    unparsed: Arc<Mutex<Option<String>>>,
    stderr: Arc<Mutex<String>>,
}

impl Proc {
    /// Start `hptp-ledger <role>` with the test defaults (the simulated clock, every address
    /// `127.0.0.1:0`, a short lease, no metrics), overridden by `env`. `env` names the
    /// database (`DATABASE_URL`).
    pub fn start(role: &str, env: &[(&str, String)]) -> Proc {
        let mut vars: HashMap<String, String> = [
            ("PRODUCT_PATH", super::product_path().display().to_string()),
            ("CLOCK", "simulated".into()),
            ("OPERATOR_TOKEN", OPERATOR_TOKEN.into()),
            ("COMMAND_ADDR", "127.0.0.1:0".into()),
            ("OPERATOR_ADDR", "127.0.0.1:0".into()),
            ("HEALTH_ADDR", "127.0.0.1:0".into()),
            ("COMMAND_VISIBILITY_SECS", "3".into()),
            ("COMMAND_STATEMENT_TIMEOUT_SECS", "2".into()),
            ("BATCH_SPOOL_DIR", super::spool_dir().display().to_string()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
        for (k, v) in env {
            vars.insert(k.to_string(), v.clone());
        }
        if let Ok(log) = std::env::var("RUST_LOG") {
            vars.entry("RUST_LOG".into()).or_insert(log);
        }
        let mut child = Command::new(env!("CARGO_BIN_EXE_hptp-ledger"))
            .arg(role)
            .env_clear()
            .envs(&vars)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let addrs = Arc::new(Mutex::new(HashMap::new()));
        let unparsed = Arc::new(Mutex::new(None));
        let stderr = Arc::new(Mutex::new(String::new()));
        let out = child.stdout.take().unwrap();
        let found = addrs.clone();
        let bad = unparsed.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(out).lines() {
                let Ok(line) = line else { break };
                if let Some(rest) = line.strip_prefix("hptp-ledger listening ") {
                    let mut parts = rest.split(' ');
                    let parsed = match (parts.next(), parts.next()) {
                        (Some(name), Some(addr)) => addr
                            .parse::<SocketAddr>()
                            .map(|a| (name.to_string(), a))
                            .map_err(|e| format!("{line:?}: {e}")),
                        _ => Err(format!("{line:?}: no name and address")),
                    };
                    match parsed {
                        Ok((name, addr)) => {
                            found.lock().unwrap().insert(name, addr);
                        }
                        Err(e) => {
                            bad.lock().unwrap().get_or_insert(e);
                        }
                    }
                }
            }
        });
        let mut err = child.stderr.take().unwrap();
        let kept = stderr.clone();
        std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            while let Ok(n) = err.read(&mut buf) {
                if n == 0 {
                    break;
                }
                kept.lock()
                    .unwrap()
                    .push_str(&String::from_utf8_lossy(&buf[..n]));
            }
        });
        Proc {
            role: role.to_string(),
            child,
            addrs,
            unparsed,
            stderr,
        }
    }

    /// The address of listener `name` (`command`, `operator` or `health`), once it is printed:
    /// within [`LISTENING_WITHIN`], or the test fails.
    pub async fn addr(&mut self, name: &str) -> SocketAddr {
        let deadline = Instant::now() + LISTENING_WITHIN;
        loop {
            if let Some(a) = self.addrs.lock().unwrap().get(name) {
                return *a;
            }
            if let Some(e) = self.unparsed.lock().unwrap().clone() {
                panic!(
                    "{} printed a listening line that does not parse: {e}",
                    self.role
                );
            }
            if let Ok(Some(status)) = self.child.try_wait() {
                panic!(
                    "{} exited ({status}) without listening on {name}; stderr:\n{}",
                    self.role,
                    self.stderr()
                );
            }
            if Instant::now() > deadline {
                panic!(
                    "{} printed no {name} listener within {LISTENING_WITHIN:?}; stderr:\n{}",
                    self.role,
                    self.stderr()
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Every listener printed so far.
    pub fn addrs(&self) -> HashMap<String, SocketAddr> {
        self.addrs.lock().unwrap().clone()
    }

    /// The status of `GET /health` on the `health` listener, or else `command`; `None` when
    /// neither is printed yet or nothing answers within 1 s.
    pub async fn health(&self) -> Option<u16> {
        let addr = {
            let addrs = self.addrs.lock().unwrap();
            addrs
                .get("health")
                .or_else(|| addrs.get("command"))
                .copied()
        }?;
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(1))
            .build()
            .unwrap();
        let r = http
            .get(format!("http://{addr}/health"))
            .send()
            .await
            .ok()?;
        Some(r.status().as_u16())
    }

    /// SIGKILL.
    pub fn kill(&mut self) {
        let _ = self.child.kill();
    }

    /// SIGTERM.
    pub fn term(&mut self) {
        let pid = self.child.id().to_string();
        let ok = Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success();
        assert!(ok, "kill -TERM {pid}");
    }

    /// The exit status, if the process ends within `within`.
    pub async fn wait(&mut self, within: Duration) -> Option<ExitStatus> {
        let deadline = Instant::now() + within;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return Some(status);
            }
            if Instant::now() > deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// What the process wrote to stderr so far.
    pub fn stderr(&self) -> String {
        self.stderr.lock().unwrap().clone()
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

//! `PREPARED_STATEMENTS` in the workers: each worker connection gets its own statement cache,
//! kept for the connection's life and new (empty) after a reconnect; off, nothing is cached.
mod support;

use ledger::prepared::Prepared;
use reliable_command::worker::{Failure, Handler};
use serde_json::{Value, json};
use service::workers::HandleOn;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use tokio_postgres::Client;

const SQL: &str = "SELECT 1";

/// What one `handle_on` saw: whether its cache was on, and whether [`SQL`] was cached before it
/// ran it.
type Seen = (bool, bool);

#[derive(Default)]
struct Probe {
    seen: Mutex<Vec<Seen>>,
}

impl Handler for Probe {
    async fn handle(&self, _: &mut Client, _: &Value) -> Result<(), Failure> {
        unreachable!("the worker calls handle_on")
    }
}

impl HandleOn for Probe {
    async fn handle_on(&self, c: &mut Client, p: &Prepared, _: &Value) -> Result<(), Failure> {
        let before = p.cached(SQL).is_some();
        p.query_one(&*c, SQL, &[])
            .await
            .map_err(|e| Failure::Transient(e.to_string()))?;
        self.seen.lock().unwrap().push((p.is_on(), before));
        Ok(())
    }
}

async fn send(c: &Client, n: usize) {
    for i in 0..n {
        intake::db::queue()
            .send(c, &json!({ "probe": i }), "probe")
            .await
            .unwrap();
    }
}

async fn seen(probe: &Probe, n: usize) -> Vec<Seen> {
    support::eventually(|| async {
        let seen = probe.seen.lock().unwrap().clone();
        (seen.len() >= n).then_some(seen)
    })
    .await
}

fn spawn(
    db: &support::Db,
    probe: Arc<Probe>,
    prepared_statements: bool,
) -> (watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let (stop, stopped) = watch::channel(false);
    let task = tokio::spawn(service::workers::supervise(
        db.url.clone(),
        probe,
        1,
        service::workers::Cell::default(),
        reliable_command::worker::Config::default(),
        prepared_statements,
        stopped,
        Arc::new(AtomicUsize::new(0)),
    ));
    (stop, task)
}

#[tokio::test]
async fn on_a_worker_connection_keeps_its_cache_until_it_reconnects() {
    let db = support::start().await;
    let probe = Arc::new(Probe::default());
    let (stop, task) = spawn(&db, probe.clone(), true);
    send(&db.client, 3).await;
    assert_eq!(
        seen(&probe, 3).await,
        [(true, false), (true, true), (true, true)]
    );
    // the worker's connection ends: it reconnects with a new, empty cache
    let ended: bool = db
        .client
        .query_one(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1",
            &[&service::db::worker_name(1)],
        )
        .await
        .unwrap()
        .get(0);
    assert!(ended);
    send(&db.client, 2).await;
    assert_eq!(seen(&probe, 5).await[3..], [(true, false), (true, true)]);
    stop.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn off_a_worker_caches_nothing() {
    let db = support::start().await;
    let probe = Arc::new(Probe::default());
    let (stop, task) = spawn(&db, probe.clone(), false);
    send(&db.client, 3).await;
    assert_eq!(seen(&probe, 3).await, [(false, false); 3]);
    stop.send(true).unwrap();
    task.await.unwrap();
}

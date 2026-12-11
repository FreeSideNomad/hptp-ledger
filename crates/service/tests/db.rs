mod support;

use service::db::{self, CONNECT_TIMEOUT, KEEPALIVE_IDLE, KEEPALIVE_INTERVAL, TCP_USER_TIMEOUT};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

/// The service's defaults where the URL sets nothing; what the URL sets is kept.
#[test]
fn the_url_settings_win_over_the_defaults() {
    let c = db::settings("postgres://u:p@db/ledger", "test").unwrap();
    assert_eq!(c.get_application_name(), Some("test"));
    assert_eq!(c.get_connect_timeout(), Some(&CONNECT_TIMEOUT));
    assert_eq!(c.get_tcp_user_timeout(), Some(&TCP_USER_TIMEOUT));
    assert_eq!(c.get_keepalives_idle(), KEEPALIVE_IDLE);
    assert_eq!(c.get_keepalives_interval(), Some(KEEPALIVE_INTERVAL));
    let c = db::settings(
        "postgres://u:p@db/ledger?connect_timeout=2&keepalives_idle=7&tcp_user_timeout=9",
        "test",
    )
    .unwrap();
    assert_eq!(c.get_connect_timeout(), Some(&Duration::from_secs(2)));
    assert_eq!(c.get_keepalives_idle(), Duration::from_secs(7));
    assert_eq!(c.get_tcp_user_timeout(), Some(&Duration::from_millis(9)));
    assert!(db::settings("not a url", "test").is_err());
}

/// Sync-posting, "What is measured": A's pool connections are `api-<host>-<i>` and B's listener
/// is `api-listener-<host>-<i>`, so that the wait sampler counts the listener apart.
#[test]
fn the_api_pool_and_the_listener_have_names_the_sampler_tells_apart() {
    assert!(db::api_name(3).starts_with("api-"));
    assert!(!db::api_name(3).starts_with(db::API_LISTENER_PREFIX));
    let l = db::api_listener_name(1);
    assert!(l.starts_with("api-listener-") && l.ends_with("-1"), "{l}");
}

/// A listener whose accept queue is full: further connection attempts get no answer, as from
/// a vanished host.
async fn black_hole() -> (TcpListener, Vec<tokio::net::TcpStream>, u16) {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let port = socket.local_addr().unwrap().port();
    let listener = socket.listen(1).unwrap();
    let mut filled = Vec::new();
    // never accepted: fill the queue until an attempt hangs
    loop {
        let attempt = tokio::net::TcpStream::connect(("127.0.0.1", port));
        match tokio::time::timeout(Duration::from_millis(300), attempt).await {
            Ok(s) => filled.push(s.unwrap()),
            Err(_) => break,
        }
    }
    (listener, filled, port)
}

/// The first host never answers the connection (a vanished primary): after its connect
/// timeout, the second host in the URL is tried. Here it answers by closing the connection
/// after a second.
#[tokio::test]
async fn the_next_host_is_tried_after_one_that_never_answers() {
    let (_hole, _filled, hole) = black_hole().await;
    let standby = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = standby.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (conn, _) = standby.accept().await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(conn);
    });
    let url = format!("postgres://u:p@127.0.0.1:{hole},127.0.0.1:{port}/db");
    let started = Instant::now();
    let r = tokio::time::timeout(CONNECT_TIMEOUT * 4, db::connect_as(&url, "test")).await;
    let took = started.elapsed();
    assert!(r.expect("connect_as gives up by itself").is_err());
    // the first host for its connect timeout, then the standby's one second
    assert!(
        took >= CONNECT_TIMEOUT + Duration::from_secs(1)
            && took < CONNECT_TIMEOUT + Duration::from_secs(3),
        "{took:?}"
    );
}

async fn setting(c: &tokio_postgres::Client) -> String {
    c.query_one("SHOW idle_in_transaction_session_timeout", &[])
        .await
        .unwrap()
        .get(0)
}

/// Spec test 5: a session that holds a row lock and goes silent is ended by the server after
/// the idle-in-transaction timeout, its lock released.
#[tokio::test]
async fn an_idle_in_transaction_session_is_ended_and_its_lock_released() {
    let pg = support::start().await;
    assert_eq!(db::IDLE_IN_TRANSACTION_TIMEOUT, "20s");
    // the setting, and the server default on the submissions connection
    assert_eq!(setting(&db::worker(&pg.url, 1).await.unwrap()).await, "20s");
    assert_eq!(setting(&db::sweep(&pg.url).await.unwrap()).await, "20s");
    assert_eq!(setting(&db::operator(&pg.url).await.unwrap()).await, "20s");
    assert_eq!(setting(&db::api(&pg.url).await.unwrap()).await, "0");

    let mut ids = Vec::new();
    for _ in 0..3 {
        let id: i64 = pg
            .client
            .query_one(
                "INSERT INTO account (transit_id, product, product_version, opened_on, open_day,
                                      engine_state, pending, version)
                 VALUES (1, 'p', 2, '2027-01-01', '2027-01-01', '{}', '{}', 0) RETURNING id",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        ids.push(id);
    }
    let url = pg.url.clone();
    let cases = [("worker", ids[0]), ("sweep", ids[1]), ("operator", ids[2])];
    let runs: Vec<_> = cases
        .into_iter()
        .map(|(role, id)| {
            let url = url.clone();
            tokio::spawn(async move {
                let c = match role {
                    "worker" => db::worker(&url, 1).await.unwrap(),
                    "sweep" => db::sweep(&url).await.unwrap(),
                    _ => db::operator(&url).await.unwrap(),
                };
                c.batch_execute("BEGIN").await.unwrap();
                c.query("SELECT id FROM account WHERE id = $1 FOR UPDATE", &[&id])
                    .await
                    .unwrap();
                let name = match role {
                    "worker" => db::worker_name(1),
                    "sweep" => db::SWEEP_NAME.to_string(),
                    _ => db::OPERATOR_NAME.to_string(),
                };
                let watcher = ledger::db::connect(&url).await.unwrap();
                let started = Instant::now();
                loop {
                    let n: i64 = watcher
                        .query_one(
                            "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1",
                            &[&name],
                        )
                        .await
                        .unwrap()
                        .get(0);
                    if n == 0 {
                        break;
                    }
                    assert!(
                        started.elapsed() < Duration::from_secs(25),
                        "{role} still connected"
                    );
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                watcher.batch_execute("BEGIN").await.unwrap();
                watcher
                    .query(
                        "SELECT id FROM account WHERE id = $1 FOR UPDATE NOWAIT",
                        &[&id],
                    )
                    .await
                    .unwrap_or_else(|e| panic!("{role}: the lock is still held: {e}"));
                watcher.batch_execute("ROLLBACK").await.unwrap();
                assert!(
                    c.query("SELECT 1", &[]).await.is_err(),
                    "{role}: the next query works"
                );
            })
        })
        .collect();
    for run in runs {
        run.await.unwrap();
    }
}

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

mod support;

use std::process::Stdio;
use std::time::Duration;
use support::{consume_until, eventually, insert, unsent_ids};
use tokio::process::Command;

const BIN: &str = env!("CARGO_BIN_EXE_hptp-relay");

#[tokio::test]
async fn a_missing_setting_stops_the_process_naming_it() {
    let out = Command::new(BIN)
        .env_clear()
        .env("KAFKA_BROKERS", "127.0.0.1:9092")
        .output()
        .await
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let log = String::from_utf8_lossy(&out.stdout);
    assert!(log.contains("DATABASE_URL is required"), "{log}");
}

#[tokio::test]
async fn a_setting_that_is_not_utf8_stops_the_process_naming_it() {
    use std::os::unix::ffi::OsStrExt;
    let out = Command::new(BIN)
        .env_clear()
        .env("DATABASE_URL", "postgres://ledger@db/ledger")
        .env("KAFKA_BROKERS", "127.0.0.1:9092")
        .env("RELAY_BATCH", std::ffi::OsStr::from_bytes(b"\xff"))
        .kill_on_drop(true)
        .output();
    let out = tokio::time::timeout(Duration::from_secs(10), out)
        .await
        .expect("exits within 10 s")
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let log = String::from_utf8_lossy(&out.stdout);
    assert!(log.contains("RELAY_BATCH is not valid UTF-8"), "{log}");
}

#[tokio::test]
async fn the_process_relays_and_stops_on_sigterm() {
    let pg = support::start_db().await;
    let k = support::start_kafka().await;
    let mut child = Command::new(BIN)
        .env_clear()
        .env("DATABASE_URL", &pg.url)
        .env("KAFKA_BROKERS", &k.brokers)
        .env("KAFKA_PARTITIONS", "3")
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    insert(&pg.client, 7, 1).await;
    eventually("the row is published", || async {
        unsent_ids(&pg.client).await.is_empty()
    })
    .await;
    let got = consume_until(&k.brokers, "events", |m| !m.is_empty()).await;
    assert_eq!(got[0].key, "7");
    let pid = child.id().unwrap().to_string();
    let killed = Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .await
        .unwrap();
    assert!(killed.success());
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("exits within 10 s")
        .unwrap();
    assert!(status.success(), "{status}");
}

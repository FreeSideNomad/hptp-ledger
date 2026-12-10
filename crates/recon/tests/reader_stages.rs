//! The reader's profiling metrics against a PostgreSQL container: `ledger_read` once per
//! read, and the queue gauge up with the reads sent and back to 0 once they are taken.
mod support;

use jiff::civil::date;
use recon::profile::Depth;
use recon::reader::{self, Purpose, Read};
use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;

fn read(account_id: i64) -> Read {
    Read {
        account_id,
        from: date(2027, 1, 1),
        products: vec![support::product()],
        purpose: Purpose::Day {
            transit: 1,
            day: date(2027, 1, 4),
        },
        not_before: None,
        reads: 1,
    }
}

fn gauge(text: &str, name: &str) -> Option<f64> {
    text.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
}

#[tokio::test]
async fn each_read_records_ledger_read_and_the_queue_falls_back_to_zero() {
    let (recorder, handle) = telemetry::recorder(&[]);
    let _recording = ::metrics::set_default_local_recorder(&recorder);
    let pg = Postgres::default()
        .with_tag("17-alpine")
        .start()
        .await
        .unwrap();
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres");
    let mut client = ledger::db::connect(&url).await.unwrap();
    ledger::db::migrate(&mut client).await.unwrap();

    let depth = Depth::default();
    let (tx, mut rx) = reader::spawn(url, depth.clone());
    // the runner raises the gauge for each read it sends; the reader task has not run yet
    // (a current-thread runtime), so the three are all queued
    for id in [1, 2, 3] {
        depth.up();
        tx.send(read(id)).unwrap();
    }
    let text = handle.render();
    assert_eq!(gauge(&text, "hptp_recon_reader_queue"), Some(3.0), "{text}");
    for _ in 0..3 {
        // no such account: the answer is `Ok(None)`
        let a = rx.recv().await.unwrap();
        assert_eq!(a.result, Ok(None));
    }
    let text = handle.render();
    assert_eq!(gauge(&text, "hptp_recon_reader_queue"), Some(0.0), "{text}");
    assert!(
        text.contains("hptp_recon_stage_seconds_bucket{stage=\"ledger_read\","),
        "{text}"
    );
    assert_eq!(
        gauge(
            &text,
            "hptp_recon_stage_seconds_count{stage=\"ledger_read\"}"
        ),
        Some(3.0),
        "{text}"
    );
    // the reader's one connection is named
    let named: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'recon-reader'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(named, 1);
}

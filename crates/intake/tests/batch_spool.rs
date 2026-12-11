//! The upload's step 2 (batch intake spec, "Upload"): every line checked, the file hashed, the
//! checked lines spooled as COPY rows, and the spool removed however the upload ends.
use bytes::Bytes;
use futures::stream;
use intake::batch::spool::{self, MAX_PROBLEMS, Spooler, UploadError};
use intake::batch::{Limits, line, partition};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use uuid::Uuid;

fn dir() -> PathBuf {
    std::env::temp_dir().join(format!("hptp-spool-test-{}", Uuid::now_v7()))
}

fn ok(lines: &[String]) -> Vec<Result<Bytes, std::io::Error>> {
    // split into uneven chunks, so lines cross chunk edges
    let all = lines.join("\n") + "\n";
    all.as_bytes()
        .chunks(7)
        .map(|c| Ok(Bytes::copy_from_slice(c)))
        .collect()
}

fn l(txn: Uuid, account: i64, kind: &str, amount: &str) -> String {
    format!(
        r#"{{"txn_id":"{txn}","account_id":{account},"kind":"{kind}","amount":"{amount}","value_date":"2027-01-01"}}"#
    )
}

fn files(dir: &PathBuf) -> usize {
    std::fs::read_dir(dir).unwrap().count()
}

#[tokio::test]
async fn a_good_file_is_spooled_as_copy_rows_with_partition_and_compact_body() {
    let d = dir();
    let s = Spooler::open(d.clone()).unwrap();
    let batch = Uuid::now_v7();
    let (t1, t2) = (Uuid::now_v7(), Uuid::now_v7());
    let lines = vec![l(t1, 1, "deposit", "10.00"), l(t2, 7, "withdrawal", "2.5")];
    let raw = lines.join("\n") + "\n";
    let sp = spool::spool(&s, batch, stream::iter(ok(&lines)), &Limits::default())
        .await
        .unwrap();
    assert_eq!(sp.lines, 2);
    assert_eq!(sp.sha256, <[u8; 32]>::from(Sha256::digest(raw.as_bytes())));
    assert_eq!(sp.partitions, vec![14, 45]);
    let text = std::fs::read_to_string(sp.file.path()).unwrap();
    let rows: Vec<Vec<&str>> = text.lines().map(|r| r.split('\t').collect()).collect();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0][..5],
        [
            batch.to_string().as_str(),
            "1",
            "45",
            "1",
            t1.to_string().as_str()
        ]
    );
    let body: serde_json::Value = serde_json::from_str(rows[1][5]).unwrap();
    assert_eq!(body["kind"], "withdrawal");
    assert_eq!(body["amount"], "2.5");
    assert_eq!(body["account_id"], 7);
    assert_eq!(partition(7), 14);
    let path = sp.file.path().to_path_buf();
    drop(sp);
    assert!(!path.exists());
}

#[tokio::test]
async fn problems_are_listed_with_their_line_numbers_up_to_100() {
    let d = dir();
    let s = Spooler::open(d.clone()).unwrap();
    let t = Uuid::now_v7();
    let mut lines = vec![
        l(Uuid::now_v7(), 1, "deposit", "10.00"),
        "not json".to_string(),
        l(Uuid::nil(), 1, "deposit", "10.00"),
        l(Uuid::now_v7(), 1, "opening", "10.00"),
        l(Uuid::now_v7(), 1, "deposit", "0"),
        l(Uuid::now_v7(), 0, "deposit", "1.00"),
        l(Uuid::now_v7(), 1, "deposit", "1.001"),
        l(t, 1, "deposit", "1.00"),
        l(t, 1, "deposit", "1.00"),
        format!(
            r#"{{"txn_id":"{}","account_id":1,"kind":"deposit","amount":"1","value_date":"2027-01-01","extra":1}}"#,
            Uuid::now_v7()
        ),
        String::new(),
    ];
    for _ in 0..200 {
        lines.push("{".into());
    }
    let e = spool::spool(
        &s,
        Uuid::now_v7(),
        stream::iter(ok(&lines)),
        &Limits::default(),
    )
    .await
    .unwrap_err();
    let UploadError::Invalid(p) = e else {
        panic!("{e:?}")
    };
    assert_eq!(p.len(), MAX_PROBLEMS);
    for (i, want) in [
        (0, "line 2: "),
        (1, "line 3: txn_id must not be nil"),
        (2, "line 4: "),
        (3, "line 5: amount"),
        (4, "line 6: account_id must be positive"),
        (5, "line 7: "),
        (6, "line 9: txn_id "),
        (7, "line 10: "),
        (8, "line 11: empty line"),
    ] {
        assert!(
            p[i].starts_with(want),
            "{i}: {} does not start with {want}",
            p[i]
        );
    }
    assert!(p[6].contains("repeats an earlier line"), "{}", p[6]);
    assert_eq!(files(&d), 0);
}

#[tokio::test]
async fn an_empty_file_is_a_problem() {
    let s = Spooler::open(dir()).unwrap();
    let e = spool::spool(
        &s,
        Uuid::now_v7(),
        stream::iter(ok(&[])),
        &Limits::default(),
    )
    .await
    .unwrap_err();
    // `ok(&[])` sends one "\n": an empty line; a body with no bytes at all is the same
    assert!(
        matches!(e, UploadError::Invalid(ref p) if p[0].contains("empty")),
        "{e:?}"
    );
    let none: Vec<Result<Bytes, std::io::Error>> = vec![];
    let e = spool::spool(&s, Uuid::now_v7(), stream::iter(none), &Limits::default())
        .await
        .unwrap_err();
    assert!(
        matches!(e, UploadError::Invalid(ref p) if p == &vec!["the file is empty".to_string()]),
        "{e:?}"
    );
}

#[tokio::test]
async fn past_the_limits_is_too_large_and_leaves_no_spool() {
    let d = dir();
    let s = Spooler::open(d.clone()).unwrap();
    let four: Vec<String> = (0..4)
        .map(|_| l(Uuid::now_v7(), 1, "deposit", "1.00"))
        .collect();
    let small = Limits {
        max_lines: 3,
        ..Limits::default()
    };
    let e = spool::spool(&s, Uuid::now_v7(), stream::iter(ok(&four)), &small)
        .await
        .unwrap_err();
    assert!(
        matches!(e, UploadError::TooLarge(ref m) if m.contains("3 lines")),
        "{e:?}"
    );
    let small = Limits {
        max_bytes: 100,
        ..Limits::default()
    };
    let e = spool::spool(&s, Uuid::now_v7(), stream::iter(ok(&four)), &small)
        .await
        .unwrap_err();
    assert!(
        matches!(e, UploadError::TooLarge(ref m) if m.contains("100 bytes")),
        "{e:?}"
    );
    let small = Limits {
        max_line_bytes: 64,
        ..Limits::default()
    };
    let e = spool::spool(&s, Uuid::now_v7(), stream::iter(ok(&four)), &small)
        .await
        .unwrap_err();
    assert!(
        matches!(e, UploadError::TooLarge(ref m) if m.contains("line 1") && m.contains("64 bytes")),
        "{e:?}"
    );
    assert_eq!(files(&d), 0);
}

#[tokio::test]
async fn crlf_and_a_missing_last_newline_are_accepted() {
    let s = Spooler::open(dir()).unwrap();
    let body = format!(
        "{}\r\n{}",
        l(Uuid::now_v7(), 1, "deposit", "1.00"),
        l(Uuid::now_v7(), 2, "deposit", "1.00")
    );
    let chunks: Vec<Result<Bytes, std::io::Error>> = vec![Ok(Bytes::from(body))];
    let sp = spool::spool(&s, Uuid::now_v7(), stream::iter(chunks), &Limits::default())
        .await
        .unwrap();
    assert_eq!(sp.lines, 2);
}

#[tokio::test]
async fn a_body_error_is_a_dropped_client_and_leaves_no_spool() {
    let d = dir();
    let s = Spooler::open(d.clone()).unwrap();
    let chunks: Vec<Result<Bytes, std::io::Error>> = vec![
        Ok(Bytes::from(l(Uuid::now_v7(), 1, "deposit", "1.00") + "\n")),
        Err(std::io::Error::other("reset by peer")),
    ];
    let e = spool::spool(&s, Uuid::now_v7(), stream::iter(chunks), &Limits::default())
        .await
        .unwrap_err();
    assert!(matches!(e, UploadError::Body(_)), "{e:?}");
    assert_eq!(files(&d), 0);
}

#[tokio::test]
async fn opening_a_spooler_removes_leftover_spools() {
    let d = dir();
    std::fs::create_dir_all(&d).unwrap();
    std::fs::write(d.join("left-by-a-crash.copy"), "x").unwrap();
    let s = Spooler::open(d.clone()).unwrap();
    assert_eq!(s.dir(), d.as_path());
    assert_eq!(files(&d), 0);
}

#[tokio::test]
async fn hash_only_hashes_the_bytes_and_checks_only_their_size() {
    let raw = "anything at all\nnot checked\n";
    let chunks: Vec<Result<Bytes, std::io::Error>> = vec![Ok(Bytes::from(raw))];
    let h = spool::hash_only(stream::iter(chunks), &Limits::default())
        .await
        .unwrap();
    assert_eq!(h, <[u8; 32]>::from(Sha256::digest(raw.as_bytes())));
    let chunks: Vec<Result<Bytes, std::io::Error>> = vec![Ok(Bytes::from(raw))];
    let small = Limits {
        max_bytes: 4,
        ..Limits::default()
    };
    assert!(matches!(
        spool::hash_only(stream::iter(chunks), &small).await,
        Err(UploadError::TooLarge(_))
    ));
}

#[test]
fn copy_rows_escape_backslashes_and_carry_the_batch_id() {
    let c = line::check(
        3,
        br#"{"txn_id":"0193b3a0-0000-7000-8000-000000000001","account_id":5,"kind":"deposit","amount":"1.00","value_date":"2027-01-01"}"#,
    )
    .unwrap();
    let batch = Uuid::nil();
    let row = line::copy_row(batch, &c);
    assert!(row.ends_with('\n'));
    assert_eq!(row.matches('\t').count(), 5);
    assert!(row.starts_with(&format!("{batch}\t3\t{}\t5\t", partition(5))));
    let mut fake = c.clone();
    fake.body = serde_json::json!({"note": "a\\b"});
    assert!(line::copy_row(batch, &fake).contains(r#"{"note":"a\\\\b"}"#));
}

//! Task 6: the GL adapter (contract 5), against days written by the GL's own writer
//! (`gl::files::build`, `gl::write::put_manifest`) on a local object store.
use bytes::Bytes;
use gl::files::{self, Counts, MANIFEST};
use gl::line::Line;
use gl::rules::Entry;
use jiff::civil::{Date, date};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use recon::adapters::gl::GlSource;
use recon::check::{Ours, Source, compare};
use recon::report::Total;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::sync::Arc;

const T: i32 = 7;
const D: Date = date(2027, 1, 4);

fn line(account_id: i64, sequence: i64, posting_type: &str, amount: Decimal) -> (Line, Entry) {
    let l = Line {
        account_id,
        transit_id: T,
        sequence,
        parent_sequence: None,
        booking_date: D,
        value_date: D,
        posting_type: posting_type.into(),
        adjustment: false,
        amount,
        txn_id: None,
    };
    let e = Entry {
        debit: "1000".into(),
        credit: "2000".into(),
        gl_amount: amount.abs(),
        effective_from: date(2027, 1, 1),
    };
    (l, e)
}

/// Accounts 1 and 2: deposits of 100 and 50.25, a withdrawal of 30, and a fee refunded (−5).
fn lines() -> Vec<(Line, Entry)> {
    vec![
        line(1, 1, "deposit", dec!(100)),
        line(1, 2, "fee", dec!(-5)),
        line(2, 1, "deposit", dec!(50.25)),
        line(2, 2, "withdrawal", dec!(30)),
    ]
}

fn total(posting_type: &str, count: u64, amount: Decimal) -> Total {
    Total {
        event_type: posting_type.into(),
        posting_type: posting_type.into(),
        adjustment: false,
        item: None,
        count,
        amount,
    }
}

/// Reconciliation's view of the same day.
fn ours() -> Ours {
    Ours {
        transit_id: T,
        day: D,
        counted: vec![1, 2],
        failed: Vec::new(),
        totals: vec![
            total("deposit", 2, dec!(150.25)),
            total("fee", 1, dec!(-5)),
            total("withdrawal", 1, dec!(30)),
        ],
    }
}

fn local() -> Arc<dyn ObjectStore> {
    let dir = std::env::temp_dir().join(format!("recon-gl-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    Arc::new(LocalFileSystem::new_with_prefix(dir).unwrap())
}

/// Write the day as the GL does: the files, then the manifest, put create-only.
async fn write(objects: &dyn ObjectStore, lines: &[(Line, Entry)], counts: &Counts) {
    let day = files::build(T, D, lines, counts, "rules-sha").unwrap();
    let prefix = files::prefix(T, D);
    for (name, bytes) in day.objects() {
        let path = Path::from(format!("{prefix}/{name}"));
        if name == MANIFEST {
            gl::write::put_manifest(objects, &path, bytes)
                .await
                .unwrap();
        } else {
            objects
                .put(&path, PutPayload::from_bytes(bytes.clone()))
                .await
                .unwrap();
        }
    }
}

fn counts(accounts: &[i64], failed: &[i64]) -> Counts {
    Counts {
        accounts: accounts.to_vec(),
        accounts_failed: failed.to_vec(),
    }
}

#[tokio::test]
async fn a_day_without_a_manifest_is_not_closed() {
    let objects = local();
    let gl = GlSource::new(objects.clone());
    assert_eq!(gl.day(T, D, &[1, 2]).await.unwrap(), None);
    // the files without the manifest: still not closed
    let day = files::build(T, D, &lines(), &counts(&[1, 2], &[]), "r").unwrap();
    let path = Path::from(format!("{}/{}", files::prefix(T, D), files::DETAILS));
    objects
        .put(&path, PutPayload::from_bytes(day.details))
        .await
        .unwrap();
    assert_eq!(gl.day(T, D, &[1, 2]).await.unwrap(), None);
}

#[tokio::test]
async fn a_day_the_gl_wrote_agrees() {
    let objects = local();
    write(objects.as_ref(), &lines(), &counts(&[1, 2], &[])).await;
    let s = GlSource::new(objects)
        .day(T, D, &[1, 2])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s.accounts, [1, 2].into());
    assert_eq!(s.totals[&("fee".to_string(), false)], (1, dec!(-5)));
    assert_eq!(s.posting_types, None, "the GL keeps every posting type");
    let c = compare(&ours(), "gl", &s);
    assert!(c.differences.is_empty(), "{c:?}");
    assert!(c.missing_accounts.is_empty() && c.unknown_accounts.is_empty() && c.damaged.is_empty());
}

#[tokio::test]
async fn a_posting_missing_from_the_gl_is_a_difference() {
    let objects = local();
    let mut l = lines();
    l.remove(2);
    write(objects.as_ref(), &l, &counts(&[1, 2], &[])).await;
    let s = GlSource::new(objects)
        .day(T, D, &[1, 2])
        .await
        .unwrap()
        .unwrap();
    let c = compare(&ours(), "gl", &s);
    assert_eq!(c.differences.len(), 1, "{c:?}");
    assert_eq!(c.differences[0].posting_type, "deposit");
    assert_eq!(
        (c.differences[0].count, c.differences[0].source_count),
        (2, 1)
    );
}

#[tokio::test]
async fn an_account_missing_from_the_gls_set_is_reported() {
    let objects = local();
    write(objects.as_ref(), &lines(), &counts(&[1, 9], &[])).await;
    let s = GlSource::new(objects)
        .day(T, D, &[1, 2])
        .await
        .unwrap()
        .unwrap();
    let c = compare(&ours(), "gl", &s);
    assert_eq!((c.missing_accounts, c.unknown_accounts), (vec![2], vec![9]));
}

/// LedgerTM addition 4: the GL closed D with account 2 announced failed; reconciliation
/// reported D after 2's `day_closed` for D arrived.
#[tokio::test]
async fn a_day_closed_applied_after_the_gl_closed_the_day_is_reported() {
    let objects = local();
    write(objects.as_ref(), &lines(), &counts(&[1, 2], &[2])).await;
    let s = GlSource::new(objects)
        .day(T, D, &[1, 2])
        .await
        .unwrap()
        .unwrap();
    let c = compare(&ours(), "gl", &s);
    assert_eq!((c.source_failed, c.late_day_closed), (vec![2], vec![2]));
}

#[tokio::test]
async fn a_damaged_file_is_a_finding_not_a_retry() {
    let objects = local();
    write(objects.as_ref(), &lines(), &counts(&[1, 2], &[])).await;
    let details = Path::from(format!("{}/{}", files::prefix(T, D), files::DETAILS));
    let mut bytes = objects
        .get(&details)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec();
    let last = bytes.len() - 1;
    bytes[last / 2] ^= 0xff;
    objects
        .put(&details, PutPayload::from_bytes(Bytes::from(bytes)))
        .await
        .unwrap();
    let s = GlSource::new(objects)
        .day(T, D, &[1, 2])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s.damaged, vec![files::DETAILS.to_string()]);
    let c = compare(&ours(), "gl", &s);
    assert_eq!(c.damaged, vec![files::DETAILS.to_string()]);
    assert!(c.differences.is_empty(), "the totals are not compared");
}

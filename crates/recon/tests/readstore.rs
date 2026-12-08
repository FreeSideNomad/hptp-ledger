//! Task 6: the read-store adapter (contract 5). The closed rule on its own, then against
//! documents written by the read store's own writer (`readstore::store::ReadStore`) in a
//! MongoDB container.
use completeness::{AccountProgress, Diverged};
use jiff::civil::{Date, date};
use readstore::store::{AccountDoc, PostingRow, ReadStore};
use recon::adapters::readstore::{ReadStoreSource, Stored, judge};
use recon::check::{Ours, Source, compare};
use recon::report::Total;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::BTreeMap;
use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::mongo::Mongo;

const T: i32 = 7;
const D: Date = date(2027, 1, 4);

/// Held on transit `T` since `D`, closed through `closed`.
fn progress(id: i64, closed: Date) -> AccountProgress {
    let mut p = AccountProgress::new(id);
    p.transit_id = Some(T);
    p.opened_on = Some(D);
    p.last = 3;
    p.closed_through = Some(closed);
    p
}

fn stored(id: i64, rev: i64, closed: Date) -> Stored {
    Stored {
        id,
        rev,
        progress: progress(id, closed),
    }
}

#[test]
fn the_day_is_closed_only_if_every_counted_account_is_done_and_unchanged() {
    let both = vec![stored(1, 4, D), stored(2, 9, D)];
    let totals = BTreeMap::new();
    let closed = judge(T, D, &[1, 2], &both, &both, totals.clone()).unwrap();
    assert_eq!(closed.accounts, [1, 2].into());

    // a counted account changed between the two reads of `accounts`
    let again = vec![stored(1, 4, D), stored(2, 10, D)];
    assert_eq!(judge(T, D, &[1, 2], &both, &again, totals.clone()), None);
    // a counted account the read store does not hold yet
    assert_eq!(judge(T, D, &[1, 2, 3], &both, &both, totals.clone()), None);
    // not done for the day
    let behind = vec![stored(1, 4, D), stored(2, 9, date(2027, 1, 3))];
    assert_eq!(judge(T, D, &[1, 2], &behind, &behind, totals.clone()), None);
    // diverged
    let mut d = both.clone();
    d[1].progress.diverged = Some(Diverged::due_now(4));
    assert_eq!(judge(T, D, &[1, 2], &d, &d, totals.clone()), None);
    // on another transit
    let mut moved = both.clone();
    moved[1].progress.transit_id = Some(8);
    assert_eq!(judge(T, D, &[1, 2], &both, &moved, totals.clone()), None);
    // an account reconciliation did not count, counting on the day and not done
    let extra = vec![
        stored(1, 4, D),
        stored(2, 9, D),
        stored(5, 1, date(2027, 1, 3)),
    ];
    assert_eq!(judge(T, D, &[1, 2], &extra, &both, totals), None);
}

#[test]
fn the_failed_list_is_the_accounts_announced_failed_for_the_day() {
    let mut s = vec![stored(1, 1, D), stored(2, 1, date(2027, 1, 3))];
    s[1].progress.failed_through = Some(D);
    let day = judge(T, D, &[1, 2], &s, &s, BTreeMap::new()).unwrap();
    assert_eq!(day.failed, [2].into());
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

/// Reconciliation's view: deposits 100 and 50.25, a withdrawal of 30, a fee refunded (−5),
/// and an accrual, which the read store does not keep.
fn ours(counted: Vec<i64>) -> Ours {
    Ours {
        transit_id: T,
        day: D,
        counted,
        failed: Vec::new(),
        totals: vec![
            total("accrual", 31, dec!(0.0123456789)),
            total("deposit", 2, dec!(150.25)),
            total("fee", 1, dec!(-5)),
            total("withdrawal", 1, dec!(30)),
        ],
    }
}

fn posting(account_id: i64, sequence: i64, posting_type: &str, amount: Decimal) -> PostingRow {
    PostingRow {
        account_id,
        transit_id: T,
        event_type: posting_type.into(),
        item: None,
        month: None,
        posting_type: posting_type.into(),
        booking_date: D,
        value_date: D,
        amount,
        adjustment: false,
        sequence,
        parent_sequence: None,
        txn_id: None,
        version: Some(sequence + 1),
        event_id: None,
        recorded_at: None,
    }
}

/// Store an account's progress as the read store does: a conditional replace on `rev`.
async fn commit(store: &ReadStore, p: AccountProgress) {
    let rev = store
        .account(p.account_id)
        .await
        .unwrap()
        .map_or(0, |d| d.rev);
    let mut doc = AccountDoc::new(p.account_id);
    doc.progress = p;
    store.commit(&doc, rev).await.unwrap();
}

#[tokio::test]
async fn the_read_store_day_against_mongodb() {
    let mongo = Mongo::default().with_tag("7.0").start().await.unwrap();
    let port = mongo.get_host_port_ipv4(27017).await.unwrap();
    let uri = format!("mongodb://127.0.0.1:{port}");
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let store = ReadStore::new(client, "readstore").await.unwrap();
    let source = ReadStoreSource::connect(&uri, "readstore").await.unwrap();

    commit(&store, progress(1, D)).await;
    commit(&store, progress(2, D)).await;
    for p in [
        posting(1, 1, "deposit", dec!(100)),
        posting(1, 2, "fee", dec!(-5)),
        posting(2, 1, "deposit", dec!(50.25)),
        posting(2, 2, "withdrawal", dec!(30)),
    ] {
        store.put_posting(&p).await.unwrap();
    }

    // agreeing, on the kept posting types only
    let s = source.day(T, D, &[1, 2]).await.unwrap().expect("closed");
    let kept = readstore::body::KEPT_POSTING_TYPES.map(String::from).into();
    assert_eq!(s.posting_types, Some(kept));
    let c = compare(&ours(vec![1, 2]), "readstore", &s);
    assert!(c.differences.is_empty(), "{c:?}");
    assert!(c.missing_accounts.is_empty() && c.unknown_accounts.is_empty());

    // a counted account the read store does not hold: not closed yet, not a difference
    assert_eq!(source.day(T, D, &[1, 2, 3]).await.unwrap(), None);

    // a posting missing
    let postings = mongodb::Client::with_uri_str(&uri)
        .await
        .unwrap()
        .database("readstore")
        .collection::<mongodb::bson::Document>("postings");
    postings
        .delete_one(mongodb::bson::doc! { "_id": "2:2" })
        .await
        .unwrap();
    let s = source.day(T, D, &[1, 2]).await.unwrap().unwrap();
    let c = compare(&ours(vec![1, 2]), "readstore", &s);
    assert_eq!(c.differences.len(), 1, "{c:?}");
    assert_eq!(c.differences[0].posting_type, "withdrawal");

    // an account counted by the read store and not by reconciliation
    commit(&store, progress(4, D)).await;
    let s = source.day(T, D, &[1, 2]).await.unwrap().unwrap();
    assert_eq!(
        compare(&ours(vec![1, 2]), "readstore", &s).unknown_accounts,
        vec![4]
    );

    // a counted account diverged while a repair changes its postings: not closed yet
    let mut p = progress(2, D);
    p.diverged = Some(Diverged::due_now(3));
    commit(&store, p).await;
    assert_eq!(source.day(T, D, &[1, 2, 4]).await.unwrap(), None);
}

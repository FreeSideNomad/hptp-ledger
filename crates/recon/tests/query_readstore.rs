//! Recon by query's read-store reads (plan 9b, Task 4) against MongoDB 7.0, seeded through the
//! read store's own writes.
use completeness::Diverged;
use jiff::civil::Date;
use mongodb::bson::{Document, doc};
use readstore::store::{AccountDoc, PositionsAsOf, PostingRow, ReadStore, to_decimal128};
use recon::readstore::StoreReader;
use recon::shapes::{StoreAccount, StoreAsOf, StorePostings};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::BTreeMap;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::mongo::Mongo;

fn d(s: &str) -> Date {
    s.parse().unwrap()
}

struct Env {
    uri: String,
    store: ReadStore,
    reader: StoreReader,
    _mongo: ContainerAsync<Mongo>,
}

async fn start() -> Env {
    let mongo = Mongo::default().with_tag("7.0").start().await.unwrap();
    let port = mongo.get_host_port_ipv4(27017).await.unwrap();
    let uri = format!("mongodb://127.0.0.1:{port}");
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let store = ReadStore::new(client, "readstore").await.unwrap();
    let reader = StoreReader::connect(&uri, "readstore").await.unwrap();
    Env {
        uri,
        store,
        reader,
        _mongo: mongo,
    }
}

/// A document of transit `transit`, opened on the 1st, closed through `closed_through`, with
/// `balance` and an on-time `day_closed` for the same day.
async fn put(s: &ReadStore, id: i64, transit: i32, closed_through: &str, balance: Decimal) {
    let mut a = AccountDoc::new(id);
    a.progress.transit_id = Some(transit);
    a.progress.opened_on = Some(d("2027-01-01"));
    a.progress.closed_through = Some(d(closed_through));
    a.progress.last = 3;
    a.positions = doc! {
        "balance": to_decimal128(balance).unwrap(),
        "fees_charged": to_decimal128(dec!(1.50)).unwrap(),
    };
    a.positions_as_of = Some(PositionsAsOf {
        version: 3,
        day: Some(closed_through.into()),
        late: Some(false),
    });
    s.commit(&a, 0).await.unwrap();
}

fn expected(id: i64, closed_through: &str, balance: Decimal) -> StoreAccount {
    StoreAccount {
        id,
        rev: 1,
        opened_on: Some(d("2027-01-01")),
        closed_through: Some(d(closed_through)),
        diverged: false,
        positions: BTreeMap::from([
            ("balance".to_string(), balance),
            ("fees_charged".to_string(), dec!(1.5)),
        ]),
        as_of: Some(StoreAsOf {
            version: 3,
            day: Some(d(closed_through)),
            late: Some(false),
        }),
    }
}

fn ids(v: &[StoreAccount]) -> Vec<i64> {
    v.iter().map(|a| a.id).collect()
}

#[tokio::test]
async fn a_transits_documents_are_read_in_chunks_by_id() {
    let env = start().await;
    for (id, transit) in [(1, 1), (2, 2), (3, 1), (4, 2), (5, 1)] {
        put(&env.store, id, transit, "2027-01-04", Decimal::from(id)).await;
    }
    // a document with no transit yet is not the transit's
    env.store.commit(&AccountDoc::new(6), 0).await.unwrap();
    let r = &env.reader;
    let first = r.accounts_chunk(1, 0, 2).await.unwrap();
    assert_eq!(
        first,
        [
            expected(1, "2027-01-04", dec!(1)),
            expected(3, "2027-01-04", dec!(3))
        ]
    );
    assert_eq!(ids(&r.accounts_chunk(1, 3, 2).await.unwrap()), [5]);
    assert!(r.accounts_chunk(1, 5, 2).await.unwrap().is_empty());
    assert_eq!(ids(&r.accounts_chunk(2, 0, 10).await.unwrap()), [2, 4]);
}

#[tokio::test]
async fn documents_are_read_by_id_with_their_readiness_and_as_of() {
    let env = start().await;
    put(&env.store, 1, 1, "2027-01-04", dec!(10)).await;
    // diverged, after a repair snapshot: no day, no late
    let mut a = AccountDoc::new(2);
    a.progress.transit_id = Some(1);
    a.progress.diverged = Some(Diverged::due_now(4));
    a.positions_as_of = Some(PositionsAsOf {
        version: 4,
        day: None,
        late: None,
    });
    env.store.commit(&a, 0).await.unwrap();
    // never closed, no positions yet
    let mut b = AccountDoc::new(3);
    b.progress.transit_id = Some(1);
    env.store.commit(&b, 0).await.unwrap();
    // a late day_closed, written twice: rev 2
    put(&env.store, 4, 1, "2027-01-03", dec!(7)).await;
    let mut late = env.store.account(4).await.unwrap().unwrap();
    late.positions_as_of.as_mut().unwrap().late = Some(true);
    env.store.commit(&late, 1).await.unwrap();

    let read = env.reader.accounts(&[4, 99, 3, 2, 1]).await.unwrap();
    assert_eq!(ids(&read), [1, 2, 3, 4]);
    assert_eq!(read[0], expected(1, "2027-01-04", dec!(10)));
    assert!(read[0].ready(d("2027-01-04")) && !read[0].ready(d("2027-01-05")));
    assert_eq!(
        read[1],
        StoreAccount {
            id: 2,
            rev: 1,
            opened_on: None,
            closed_through: None,
            diverged: true,
            positions: BTreeMap::new(),
            as_of: Some(StoreAsOf {
                version: 4,
                day: None,
                late: None
            }),
        }
    );
    assert_eq!((read[2].diverged, &read[2].as_of), (false, &None));
    assert_eq!(read[3].rev, 2);
    assert_eq!(read[3].as_of.as_ref().unwrap().late, Some(true));
    assert!(env.reader.accounts(&[]).await.unwrap().is_empty());
}

#[allow(clippy::too_many_arguments)]
fn posting(
    account_id: i64,
    transit_id: i32,
    sequence: i64,
    booked: &str,
    posting_type: &str,
    adjustment: bool,
    amount: Decimal,
) -> PostingRow {
    PostingRow {
        account_id,
        transit_id,
        event_type: posting_type.into(),
        item: None,
        month: None,
        posting_type: posting_type.into(),
        booking_date: d(booked),
        value_date: d(booked),
        amount,
        adjustment,
        sequence,
        parent_sequence: None,
        txn_id: None,
        version: Some(sequence),
        event_id: None,
        recorded_at: None,
    }
}

fn sums(v: &[(i64, &str, bool, u64, Decimal)]) -> StorePostings {
    v.iter()
        .map(|(a, t, j, n, x)| ((*a, t.to_string(), *j), (*n, *x)))
        .collect()
}

#[tokio::test]
async fn postings_are_summed_per_account_type_and_adjustment_in_decimal128() {
    let env = start().await;
    let day = "2027-01-04";
    for p in [
        // amounts a binary double cannot sum exactly
        posting(1, 1, 1, day, "deposit", false, dec!(0.1)),
        posting(1, 1, 2, day, "deposit", false, dec!(0.2)),
        posting(
            1,
            1,
            3,
            day,
            "deposit",
            false,
            dec!(1234567890123.4567890123),
        ),
        posting(1, 1, 4, day, "fee", false, dec!(5)),
        posting(1, 1, 5, day, "fee", false, dec!(-2)),
        posting(1, 1, 6, day, "fee", true, dec!(3)),
        posting(2, 1, 1, day, "withdrawal", false, dec!(30)),
        // another day and another transit are not read
        posting(1, 1, 7, "2027-01-05", "deposit", false, dec!(99)),
        posting(3, 2, 1, day, "deposit", false, dec!(99)),
        // account 1's posting stored under another transit is not transit 1's
        posting(1, 2, 8, day, "deposit", false, dec!(77)),
    ] {
        env.store.put_posting(&p).await.unwrap();
    }
    let all = env.reader.day_postings(1, d(day)).await.unwrap();
    assert_eq!(
        all,
        sums(&[
            (1, "deposit", false, 3, dec!(1234567890123.7567890123)),
            (1, "fee", false, 2, dec!(3)),
            (1, "fee", true, 1, dec!(3)),
            (2, "withdrawal", false, 1, dec!(30)),
        ])
    );
    // the sum is decimal128 on the server, not a double
    let raw: Vec<Document> = {
        use futures::TryStreamExt;
        mongodb::Client::with_uri_str(&env.uri)
            .await
            .unwrap()
            .database("readstore")
            .collection::<Document>("postings")
            .aggregate([
                doc! { "$match": { "account_id": 1_i64, "posting_type": "deposit",
                "booking_date": day } },
                doc! { "$group": { "_id": null, "amount": { "$sum": "$amount" } } },
            ])
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap()
    };
    assert!(
        matches!(
            raw[0].get("amount"),
            Some(mongodb::bson::Bson::Decimal128(_))
        ),
        "{raw:?}"
    );

    let one = env.reader.account_postings(1, 1, d(day)).await.unwrap();
    assert_eq!(
        one,
        sums(&[
            (1, "deposit", false, 3, dec!(1234567890123.7567890123)),
            (1, "fee", false, 2, dec!(3)),
            (1, "fee", true, 1, dec!(3)),
        ])
    );
    assert!(
        env.reader
            .account_postings(1, 9, d(day))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        env.reader
            .day_postings(1, d("2027-01-06"))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        env.reader.account_postings(2, 1, d(day)).await.unwrap(),
        sums(&[(1, "deposit", false, 1, dec!(77))])
    );
}

/// MongoDB with authorization on, its users made by the stack's own
/// `deploy/stack/mongodb/users.js` (the image's initdb step), as in `deploy/stack/compose.yaml`.
#[tokio::test]
async fn the_reads_run_as_the_recon_user_with_only_find() {
    let users = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../deploy/stack/mongodb/users.js");
    let mongo = Mongo::default()
        .with_tag("7.0")
        .with_env_var("MONGO_INITDB_ROOT_USERNAME", "root")
        .with_env_var("MONGO_INITDB_ROOT_PASSWORD", "root-secret")
        .with_env_var("READSTORE_MONGO_PASSWORD", "readstore-secret")
        .with_env_var("RECON_MONGO_PASSWORD", "recon-secret")
        .with_copy_to("/docker-entrypoint-initdb.d/users.js", users)
        .start()
        .await
        .unwrap();
    let port = mongo.get_host_port_ipv4(27017).await.unwrap();
    let owner_uri = format!(
        "mongodb://readstore:readstore-secret@127.0.0.1:{port}/?authSource=readstore&serverSelectionTimeoutMS=1000"
    );
    let recon_uri = format!("mongodb://recon:recon-secret@127.0.0.1:{port}/?authSource=readstore");
    // the image's first "waiting for connections" is its init server, on the container's
    // loopback only: wait for the server that runs with the users made
    let mut owner = None;
    for _ in 0..600 {
        if let Ok(c) = mongodb::Client::with_uri_str(&owner_uri).await {
            // a find, which needs the user to exist and be authorised
            let found = c
                .database("readstore")
                .collection::<Document>("accounts")
                .find_one(doc! {})
                .await;
            if found.is_ok() {
                owner = Some(c);
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let owner = owner.expect("the read store's user, in time");
    let store = ReadStore::new(owner, "readstore").await.unwrap();
    put(&store, 1, 1, "2027-01-04", dec!(10)).await;
    put(&store, 2, 1, "2027-01-04", dec!(20)).await;
    for p in [
        posting(1, 1, 1, "2027-01-04", "deposit", false, dec!(10)),
        posting(2, 1, 1, "2027-01-04", "deposit", false, dec!(20)),
    ] {
        store.put_posting(&p).await.unwrap();
    }

    let reader = StoreReader::connect(&recon_uri, "readstore").await.unwrap();
    assert_eq!(ids(&reader.accounts_chunk(1, 0, 10).await.unwrap()), [1, 2]);
    assert_eq!(
        reader.accounts(&[2]).await.unwrap(),
        [expected(2, "2027-01-04", dec!(20))]
    );
    // the $group aggregate needs only find
    assert_eq!(
        reader.day_postings(1, d("2027-01-04")).await.unwrap(),
        sums(&[
            (1, "deposit", false, 1, dec!(10)),
            (2, "deposit", false, 1, dec!(20)),
        ])
    );
    assert_eq!(
        reader
            .account_postings(1, 2, d("2027-01-04"))
            .await
            .unwrap(),
        sums(&[(2, "deposit", false, 1, dec!(20))])
    );
    // and the user can do nothing else
    let recon = mongodb::Client::with_uri_str(&recon_uri).await.unwrap();
    let refused = recon
        .database("readstore")
        .collection::<Document>("accounts")
        .insert_one(doc! { "_id": 99_i64 })
        .await;
    assert!(refused.is_err(), "{refused:?}");
}

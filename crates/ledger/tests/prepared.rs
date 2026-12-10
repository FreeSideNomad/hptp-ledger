//! `Prepared`, the per-connection statement cache (`PREPARED_STATEMENTS`): with `on`, a
//! statement is prepared once per connection and its `Statement` reused; with `off`, every call
//! prepares, as a `&str` query does.
mod support;

use ledger::prepared::Prepared;
use tokio_postgres::{Client, Statement};

const SQL: &str = "SELECT time_zone FROM transit WHERE id = $1";

/// How many protocol-level prepared statements of `sql` this session holds.
async fn held(c: &Client, sql: &str) -> i64 {
    c.query_one(
        "SELECT count(*) FROM pg_prepared_statements WHERE statement = $1",
        &[&sql],
    )
    .await
    .unwrap()
    .get(0)
}

/// The statement's server-side name (`Statement::name` is private; its `Debug` shows it).
fn name(s: &Statement) -> String {
    let shown = format!("{s:?}");
    let from = shown.find("name: ").expect("Debug shows the name") + 6;
    shown[from..].split(',').next().unwrap().to_string()
}

#[test]
fn off_caches_nothing_and_on_starts_empty() {
    let off = Prepared::new(false);
    assert!(!off.is_on());
    assert!(off.cached(SQL).is_none());
    assert!(!Prepared::off().is_on());
    let on = Prepared::new(true);
    assert!(on.is_on());
    assert!(on.cached(SQL).is_none());
}

#[tokio::test]
async fn on_prepares_once_per_connection_and_reuses_the_statement() {
    let db = support::start().await;
    let p = Prepared::new(true);
    assert!(p.cached(SQL).is_none());
    let rows = p
        .query(&db.client, SQL, &[&support::TRANSIT])
        .await
        .unwrap();
    assert_eq!(rows[0].get::<_, String>(0), support::TIME_ZONE);
    let first = p.cached(SQL).expect("cached on first use");
    let row = p
        .query_one(&db.client, SQL, &[&support::TRANSIT])
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), support::TIME_ZONE);
    let second = p.cached(SQL).unwrap();
    assert_eq!(name(&first), name(&second), "the cached statement is run");
    assert_eq!(held(&db.client, SQL).await, 1);
    // `statement` hands back the cached one, without preparing again
    assert_eq!(
        name(&p.statement(&db.client, SQL).await.unwrap()),
        name(&first)
    );
    assert_eq!(held(&db.client, SQL).await, 1);
}

#[tokio::test]
async fn off_prepares_on_every_call_and_keeps_nothing() {
    let db = support::start().await;
    let p = Prepared::new(false);
    for _ in 0..3 {
        let row = p
            .query_opt(&db.client, SQL, &[&support::TRANSIT])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.get::<_, String>(0), support::TIME_ZONE);
        assert!(p.cached(SQL).is_none());
    }
    // each call's statement was closed after it ran, as a `&str` query's is
    assert_eq!(held(&db.client, SQL).await, 0);
    // `statement` prepares a fresh one each time
    let a = p.statement(&db.client, SQL).await.unwrap();
    let b = p.statement(&db.client, SQL).await.unwrap();
    assert_ne!(name(&a), name(&b));
}

#[tokio::test]
async fn a_cached_statement_survives_a_transaction_on_its_connection() {
    let mut db = support::start().await;
    let p = Prepared::new(true);
    {
        // prepared inside a transaction that rolls back
        let tx = db.client.transaction().await.unwrap();
        p.query_one(&tx, SQL, &[&support::TRANSIT]).await.unwrap();
        tx.rollback().await.unwrap();
    }
    let before = name(&p.cached(SQL).unwrap());
    // used on the client, then inside a committed transaction
    p.query_one(&db.client, SQL, &[&support::TRANSIT])
        .await
        .unwrap();
    let tx = db.client.transaction().await.unwrap();
    let n = p
        .execute(
            &tx,
            "UPDATE transit SET time_zone = time_zone WHERE id = $1",
            &[&support::TRANSIT],
        )
        .await
        .unwrap();
    assert_eq!(n, 1);
    p.query_one(&tx, SQL, &[&support::TRANSIT]).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(name(&p.cached(SQL).unwrap()), before);
    assert_eq!(held(&db.client, SQL).await, 1);
}

#[tokio::test]
async fn a_new_connection_starts_with_an_empty_cache() {
    let db = support::start().await;
    let first = Prepared::new(true);
    first
        .query_one(&db.client, SQL, &[&support::TRANSIT])
        .await
        .unwrap();
    let other = ledger::db::connect(&db.url).await.unwrap();
    let second = Prepared::new(true);
    assert!(second.cached(SQL).is_none());
    assert_eq!(held(&other, SQL).await, 0);
    second
        .query_one(&other, SQL, &[&support::TRANSIT])
        .await
        .unwrap();
    assert_eq!(held(&other, SQL).await, 1);
    assert_eq!(held(&db.client, SQL).await, 1);
}

//! `PREPARED_STATEMENTS`: a per-connection statement cache, keyed by SQL text.
//!
//! tokio-postgres 0.7 prepares a `&str` query on every call (a round trip for the prepare, then
//! the execute) and has no `prepare_cached` (that is deadpool-postgres's). With the cache on, a
//! connection prepares each hot statement once, on first use, and runs the cached `Statement`
//! after that. With it off, every call passes the `&str` through, exactly as before.
//!
//! A `Statement` belongs to the connection that prepared it, so there is one `Prepared` per
//! connection, created with it and passed down next to the client; a new connection starts with
//! a new, empty one. A statement prepared on a client also works inside that client's
//! transactions (they run on the same connection), and a protocol-level prepared statement
//! outlives a rolled-back transaction.
//!
//! A cached statement is a named server-side prepared statement, so PostgreSQL's plan caching
//! applies to it: after 5 executions it may switch from a custom plan (planned for each call's
//! parameters) to a generic one, if the generic plan's estimated cost is not much worse
//! (`plan_cache_mode = auto`). With the cache off each statement runs once and is always
//! planned for its parameters. A profile that compares the modes measures this too.
//!
//! `reliable-command`'s queries (`Queue::send`, `read`, `delete`, `hide`) are `&str` inside that
//! crate and stay unprepared: caching them would need a change to the crate, which the
//! profiling plan does not make. Their prepare round trips remain with the cache on.
use std::collections::HashMap;
use std::sync::Mutex;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Error, GenericClient, Row, Statement};

/// One connection's statement cache. With `on` false it caches nothing and every query
/// prepares, as a `&str` query does.
#[derive(Debug, Default)]
pub struct Prepared {
    on: bool,
    cache: Mutex<HashMap<&'static str, Statement>>,
}

impl Prepared {
    /// A new, empty cache for one connection; `on` is `PREPARED_STATEMENTS`.
    pub fn new(on: bool) -> Prepared {
        Prepared {
            on,
            cache: Mutex::default(),
        }
    }

    /// A cache that caches nothing: today's behaviour.
    pub fn off() -> Prepared {
        Prepared::new(false)
    }

    pub fn is_on(&self) -> bool {
        self.on
    }

    /// The statement cached for `sql`, if the cache is on and `sql` was prepared on this
    /// connection before.
    pub fn cached(&self, sql: &'static str) -> Option<Statement> {
        if !self.on {
            return None;
        }
        self.lock().get(sql).cloned()
    }

    /// Prepare `sql` on `c` (one round trip) and, when on, cache it. Two concurrent first uses
    /// may both prepare; the later one is kept, and either statement is valid.
    pub async fn prepare(
        &self,
        c: &impl GenericClient,
        sql: &'static str,
    ) -> Result<Statement, Error> {
        let stmt = c.prepare(sql).await?;
        if self.on {
            self.lock().insert(sql, stmt.clone());
        }
        Ok(stmt)
    }

    /// The cached statement for `sql`, or a newly prepared one.
    pub async fn statement(
        &self,
        c: &impl GenericClient,
        sql: &'static str,
    ) -> Result<Statement, Error> {
        match self.cached(sql) {
            Some(stmt) => Ok(stmt),
            None => self.prepare(c, sql).await,
        }
    }

    /// `c.query(sql, params)`, through the cache when on.
    pub async fn query(
        &self,
        c: &impl GenericClient,
        sql: &'static str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>, Error> {
        if !self.on {
            return c.query(sql, params).await;
        }
        let stmt = self.statement(c, sql).await?;
        c.query(&stmt, params).await
    }

    /// `c.query_opt(sql, params)`, through the cache when on.
    pub async fn query_opt(
        &self,
        c: &impl GenericClient,
        sql: &'static str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, Error> {
        if !self.on {
            return c.query_opt(sql, params).await;
        }
        let stmt = self.statement(c, sql).await?;
        c.query_opt(&stmt, params).await
    }

    /// `c.query_one(sql, params)`, through the cache when on.
    pub async fn query_one(
        &self,
        c: &impl GenericClient,
        sql: &'static str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Row, Error> {
        if !self.on {
            return c.query_one(sql, params).await;
        }
        let stmt = self.statement(c, sql).await?;
        c.query_one(&stmt, params).await
    }

    /// `c.execute(sql, params)`, through the cache when on.
    pub async fn execute(
        &self,
        c: &impl GenericClient,
        sql: &'static str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<u64, Error> {
        if !self.on {
            return c.execute(sql, params).await;
        }
        let stmt = self.statement(c, sql).await?;
        c.execute(&stmt, params).await
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<&'static str, Statement>> {
        self.cache.lock().unwrap_or_else(|e| e.into_inner())
    }
}

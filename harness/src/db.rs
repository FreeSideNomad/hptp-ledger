//! The harness's own database connections: every one is named `harness` (`application_name`),
//! so the wait sampler and an operator can tell them from the stack's (profiling spec, "Database
//! waits").

use tokio_postgres::{Client, Config};

/// The `application_name` of every connection the harness opens.
pub const APPLICATION_NAME: &str = "harness";

/// `url`'s configuration, named `harness`.
pub fn config(url: &str) -> Result<Config, tokio_postgres::Error> {
    let mut c: Config = url.parse()?;
    c.application_name(APPLICATION_NAME);
    Ok(c)
}

/// [`ledger::db::connect`] (ISO dates, UTC), named `harness`.
pub async fn connect(url: &str) -> Result<Client, tokio_postgres::Error> {
    ledger::db::connect_with(&config(url)?).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_harness_connection_is_named_harness() {
        let c = config("postgres://postgres:pw@127.0.0.1:5432/ledger").unwrap();
        assert_eq!(c.get_application_name(), Some("harness"));
        // a name in the URL is replaced: the harness's connections have one name
        let c = config("postgres://u@h/db?application_name=other").unwrap();
        assert_eq!(c.get_application_name(), Some("harness"));
    }
}

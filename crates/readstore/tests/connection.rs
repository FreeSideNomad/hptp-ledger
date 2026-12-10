//! The read store's connection to the ledger is named `readstore`, so the profiling sampler
//! can tell it in `pg_stat_activity`. No container: the settings are built, not connected.
use readstore::handler::connection;

#[test]
fn the_ledger_connection_is_named_readstore() {
    let c = connection("postgres://repair@ledger-db/ledger?connect_timeout=3").unwrap();
    assert_eq!(c.get_application_name(), Some("readstore"));
    assert!(c.get_keepalives());
    assert!(connection("not a url").is_err());
}

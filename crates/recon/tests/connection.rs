//! The reader's connection to the ledger, recon's only one, is named `recon-reader`, so the
//! profiling sampler can tell it in `pg_stat_activity`. No container: the settings are built,
//! not connected.
use recon::reader::connection;

#[test]
fn the_readers_connection_is_named_recon_reader() {
    let c = connection("postgres://repair@ledger-db/ledger?connect_timeout=3").unwrap();
    assert_eq!(c.get_application_name(), Some("recon-reader"));
    assert_eq!(
        c.get_connect_timeout(),
        Some(&std::time::Duration::from_secs(3))
    );
    assert!(connection("not a url").is_err());
}

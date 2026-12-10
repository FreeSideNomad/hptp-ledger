//! The GL's connections to PostgreSQL are named `gl`, so the profiling sampler can tell them
//! in `pg_stat_activity`. No container: the settings are built, not connected.
use gl::consumer;

#[test]
fn the_gls_connections_are_named_gl() {
    for url in [
        "postgres://gl:secret@db:5432/gl",
        "postgres://repair@ledger-db/ledger?connect_timeout=3",
    ] {
        let c = consumer::connection(url).unwrap();
        assert_eq!(c.get_application_name(), Some("gl"), "{url}");
    }
    // what the URL sets is kept
    let c = consumer::connection("postgres://u@h/d?connect_timeout=3").unwrap();
    assert_eq!(
        c.get_connect_timeout(),
        Some(&std::time::Duration::from_secs(3))
    );
    assert!(consumer::connection("not a url").is_err());
}

//! Plan 10, Global Constraints: the reference model depends on `rust_decimal`, `jiff` and `uuid`
//! and nothing else, so Cargo itself keeps it independent of the platform.

use std::collections::BTreeSet;

#[test]
fn the_model_depends_on_nothing_but_decimal_jiff_and_uuid() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/model/Cargo.toml");
    let text = std::fs::read_to_string(path).unwrap();
    let manifest: toml::Table = text.parse().unwrap();
    let allowed: BTreeSet<&str> = ["rust_decimal", "jiff", "uuid"].into();
    for section in ["dependencies", "build-dependencies"] {
        let Some(table) = manifest.get(section).and_then(|v| v.as_table()) else {
            continue;
        };
        let found: BTreeSet<&str> = table.keys().map(String::as_str).collect();
        assert!(
            found.is_subset(&allowed),
            "[{section}] has {:?}, only {allowed:?} are allowed",
            found.difference(&allowed).collect::<Vec<_>>()
        );
    }
    assert!(
        manifest.get("target").is_none(),
        "no target-specific dependencies"
    );
}

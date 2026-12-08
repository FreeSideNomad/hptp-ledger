//! The process `hptp-readstore`.
use std::process::Command;

#[test]
fn the_process_exits_1_without_its_settings() {
    let out = Command::new(env!("CARGO_BIN_EXE_hptp-readstore"))
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(text.contains("KAFKA_BROKERS"), "{text}");
}

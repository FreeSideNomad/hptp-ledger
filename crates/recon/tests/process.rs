//! `hptp-recon` as a process.
use std::process::Command;

#[test]
fn the_process_exits_1_without_its_settings() {
    let out = Command::new(env!("CARGO_BIN_EXE_hptp-recon"))
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let logged =
        String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr);
    assert!(logged.contains("KAFKA_BROKERS"), "{logged}");
}

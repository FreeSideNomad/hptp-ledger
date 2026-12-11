//! `hptp <role>`: the table, an unknown role, and a role's binary run in its place.

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Command;

const ROLES: [&str; 12] = [
    "all",
    "migrate",
    "api",
    "worker",
    "batch-worker",
    "sweep",
    "archiver",
    "gl",
    "readstore",
    "recon",
    "load",
    "help",
];

fn hptp() -> Command {
    Command::new(env!("CARGO_BIN_EXE_hptp"))
}

#[test]
fn help_lists_every_role() {
    let out = hptp().arg("help").output().unwrap();
    assert!(out.status.success());
    let text = String::from_utf8_lossy(&out.stdout);
    for role in ROLES {
        assert!(
            text.lines().any(|l| l.trim_start().starts_with(role)),
            "{role} in:\n{text}"
        );
    }
    assert!(text.contains("hptp-ledger"), "{text}");
    assert!(
        !text.lines().any(|l| l.trim_start().starts_with("ledger")),
        "no ledger role in:\n{text}"
    );
}

#[test]
fn an_unknown_role_exits_2_naming_the_roles() {
    for args in [&["nope"][..], &[][..], &["ledger"][..]] {
        let out = hptp().args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        let text = String::from_utf8_lossy(&out.stderr);
        for role in ROLES {
            assert!(text.contains(role), "{role} in:\n{text}");
        }
    }
}

/// A directory with a script in place of `binary` that writes its arguments and `HPTP_PROBE`.
fn fake(binary: &str) -> (PathBuf, PathBuf) {
    let dir = std::env::temp_dir().join(format!("hptp-dispatch-{}-{binary}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let out = dir.join("out.txt");
    let script = dir.join(binary);
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\necho \"$0 $* probe=$HPTP_PROBE\" > {}\nexit 7\n",
            out.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    (dir, out)
}

#[test]
fn a_role_runs_its_binary_with_the_arguments_and_the_environment() {
    for (role, binary, prefix) in [
        ("gl", "hptp-gl", ""),
        ("all", "hptp-ledger", "all "),
        ("worker", "hptp-ledger", "worker "),
        ("batch-worker", "hptp-ledger", "batch-worker "),
        ("migrate", "hptp-ledger", "migrate "),
        ("load", "hptp-load", "serve "),
    ] {
        let (dir, out) = fake(binary);
        let status = hptp()
            .args([role, "--x", "y z"])
            .env("HPTP_BIN_DIR", &dir)
            .env("HPTP_PROBE", "passed")
            .status()
            .unwrap();
        // exec: the binary's exit code is the process's
        assert_eq!(status.code(), Some(7), "{role}");
        let line = std::fs::read_to_string(&out).unwrap();
        assert_eq!(
            line.trim(),
            format!(
                "{} {prefix}--x y z probe=passed",
                dir.join(binary).display()
            ),
            "{role}"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[test]
fn a_missing_binary_is_an_error_naming_it() {
    let dir = std::env::temp_dir().join(format!("hptp-dispatch-{}-empty", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let out = hptp()
        .arg("recon")
        .env("HPTP_BIN_DIR", &dir)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(127));
    assert!(String::from_utf8_lossy(&out.stderr).contains("hptp-recon"));
    std::fs::remove_dir_all(&dir).unwrap();
}

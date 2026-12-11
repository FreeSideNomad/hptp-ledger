//! `hptp <role> [args...]`: the image's entry point. Each role is one of the image's binaries,
//! run in this process's place (`exec`) with the remaining arguments and the environment.
//!
//! A role is one entry of [`ROLES`]. The binaries are looked for beside this one, or in
//! `HPTP_BIN_DIR` if set (the tests' stand-ins).

use std::ffi::OsString;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, ExitCode};

/// A role: its name, the binary it runs, the arguments put before the caller's, and a line
/// for `hptp help`.
struct Role {
    name: &'static str,
    binary: &'static str,
    args: &'static [&'static str],
    about: &'static str,
}

const ROLES: &[Role] = &[
    Role {
        name: "all",
        binary: "hptp-ledger",
        args: &["all"],
        about: "the ledger service in one process: migrations at start, the APIs, the workers and the sweep",
    },
    Role {
        name: "migrate",
        binary: "hptp-ledger",
        args: &["migrate"],
        about: "apply the ledger's schema, then exit (one-shot)",
    },
    Role {
        name: "api",
        binary: "hptp-ledger",
        args: &["api"],
        about: "the command and operator APIs (any number of replicas)",
    },
    Role {
        name: "worker",
        binary: "hptp-ledger",
        args: &["worker"],
        about: "the intake workers and /health (any number of replicas)",
    },
    Role {
        name: "batch-worker",
        binary: "hptp-ledger",
        args: &["batch-worker"],
        about: "the batch workers and /health (any number of replicas)",
    },
    Role {
        name: "sweep",
        binary: "hptp-ledger",
        args: &["sweep"],
        about: "the sweep (one replica)",
    },
    Role {
        name: "archiver",
        binary: "hptp-archiver",
        args: &[],
        about: "the event archiver: every event as Parquet in object storage",
    },
    Role {
        name: "gl",
        binary: "hptp-gl",
        args: &[],
        about: "the GL consumer: the day's journal per transit",
    },
    Role {
        name: "readstore",
        binary: "hptp-readstore",
        args: &[],
        about: "the read store consumer: accounts and postings in MongoDB",
    },
    Role {
        name: "recon",
        binary: "hptp-recon",
        args: &[],
        about: "reconciliation: the consumers' outputs against the ledger",
    },
    Role {
        name: "load",
        binary: "hptp-load",
        args: &["serve"],
        about: "the load harness's control API and web UI (hptp-load serve)",
    },
];

fn table() -> String {
    let mut s = String::from("usage: hptp <role> [args...]\n\nroles:\n");
    for r in ROLES {
        let runs = std::iter::once(r.binary)
            .chain(r.args.iter().copied())
            .collect::<Vec<_>>()
            .join(" ");
        s.push_str(&format!("  {:<10} {:<20} {}\n", r.name, runs, r.about));
    }
    s.push_str(&format!("  {:<10} {:<20} {}\n", "help", "", "this list"));
    s
}

fn bin_dir() -> Option<PathBuf> {
    if let Some(d) = std::env::var_os("HPTP_BIN_DIR").filter(|d| !d.is_empty()) {
        return Some(d.into());
    }
    std::env::current_exe()
        .ok()
        .and_then(|e| e.parent().map(PathBuf::from))
}

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    let role = args.next();
    let rest: Vec<OsString> = args.collect();
    let name = role.as_ref().and_then(|r| r.to_str()).unwrap_or("");
    if name == "help" {
        print!("{}", table());
        return ExitCode::SUCCESS;
    }
    let Some(r) = ROLES.iter().find(|r| r.name == name) else {
        let shown = role.map_or("(none)".into(), |r| r.to_string_lossy().into_owned());
        eprint!("hptp: no role {shown}\n{}", table());
        return ExitCode::from(2);
    };
    let path = bin_dir().map_or_else(|| PathBuf::from(r.binary), |d| d.join(r.binary));
    // only returns on an error
    let e = Command::new(&path).args(r.args).args(rest).exec();
    eprintln!("hptp: {}: {e}", path.display());
    ExitCode::from(127)
}

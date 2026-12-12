//! `clickhouse-test-runner` imitates `clickhouse-client` well enough for the
//! ClickHouse core test runner (`tests/clickhouse-test`) to drive it, and runs
//! every statement through clickhouse-rs. It reads each result with
//! `Query::fetch_native()` and the public `clickhouse::native` API (the empty
//! result of a `FORMAT Null` query with `Query::fetch_bytes()`), and writes
//! the decoded values as `TabSeparated` text, so the upstream `.reference`
//! files check the decoding of the client.
//!
//! See README.md for how to run the upstream SQL tests with it.

mod args;
mod errorcodes;
mod format;
mod formats;
mod hint;
#[cfg(test)]
mod live_tests;
mod log;
mod render;
mod runner;
#[cfg(all(test, unix))]
mod script_tests;
mod split;
mod value;

use crate::args::{USAGE, parse_args, redact_password};
use crate::hint::error_name;
use crate::log::{InvocationLog, LOG_PATH_ENV};
use crate::runner::{Failure, Runner};
use crate::split::split_statements;
use std::io::{IsTerminal, Read, Write};

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let stdin = std::io::stdin();
    let terminal = stdin.is_terminal();
    let code = run_input(
        &argv,
        std::env::var(LOG_PATH_ENV).ok(),
        Input {
            stdin: &mut stdin.lock(),
            terminal,
        },
        &mut std::io::stdout().lock(),
        &mut std::io::stderr().lock(),
    );
    std::process::exit(code);
}

/// stdin, and whether it is a terminal: as clickhouse-client, the program
/// looks for data in stdin for an INSERT with inline data only when it is not
/// a terminal.
struct Input<'a> {
    stdin: &'a mut dyn Read,
    terminal: bool,
}

/// Runs the program, with a stdin that is not a terminal (for the tests).
#[cfg(test)]
pub(crate) fn run(
    argv: &[String],
    stdin: &mut dyn Read,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> i32 {
    run_with_log(
        argv,
        std::env::var(LOG_PATH_ENV).ok(),
        stdin,
        stdout,
        stderr,
    )
}

/// `run` with the path of the invocation log (`None`: no log). The tests give
/// the path here, because to set the environment variable is not safe while
/// other tests run.
#[cfg(test)]
pub(crate) fn run_with_log(
    argv: &[String],
    log_path: Option<String>,
    stdin: &mut dyn Read,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> i32 {
    run_input(
        argv,
        log_path,
        Input {
            stdin,
            terminal: false,
        },
        stdout,
        stderr,
    )
}

/// Runs one invocation of the program and returns its exit code. The log
/// goes to `log_path` (`None`: no log).
fn run_input(
    argv: &[String],
    log_path: Option<String>,
    input: Input<'_>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> i32 {
    let stdin = input.stdin;
    if argv.first().map(String::as_str) == Some("extract-from-config") {
        return extract_from_config(&argv[1..], stdout);
    }

    let mut log = InvocationLog::new(log_path);
    log.add("argv", &redact_password(argv).join(" "));

    let opts = match parse_args(argv) {
        Ok(opts) => opts,
        Err(e) => {
            let _ = write!(stderr, "Error: {e}\n\n{USAGE}");
            return 1;
        }
    };
    if opts.help {
        return match stdout.write_all(USAGE.as_bytes()) {
            Ok(()) => 0,
            Err(_) => 1,
        };
    }
    if opts.secure {
        // The harness builds clickhouse-rs with no TLS feature (Cargo.toml),
        // so the client cannot send a request to an `https` URL.
        let _ = writeln!(
            stderr,
            "Error: --secure is not supported: clickhouse-test-runner is built without a TLS feature of clickhouse-rs"
        );
        return 1;
    }

    let text = match &opts.query {
        Some(q) => q.clone(),
        None => {
            let mut buf = Vec::new();
            if let Err(e) = stdin.read_to_end(&mut buf) {
                let _ = writeln!(stderr, "Error: read stdin: {e}");
                return 1;
            }
            match String::from_utf8(buf) {
                Ok(text) => text,
                Err(e) => {
                    // `Client::query_raw` takes the SQL as `&str`.
                    let _ = writeln!(
                        stderr,
                        "Error: the input is not valid UTF-8 ({e}); clickhouse-rs takes a query as &str"
                    );
                    return 1;
                }
            }
        }
    };
    if text.trim().is_empty() {
        let _ = writeln!(
            stderr,
            "Error: no query. Use --query or write the queries to stdin."
        );
        return 1;
    }

    let stmts = split_statements(&text);
    log.add("statements", &stmts.len().to_string());
    if stmts.is_empty() {
        return 0;
    }

    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            let _ = writeln!(stderr, "Error: start the Tokio runtime: {e}");
            return 1;
        }
    };
    // With --query, an INSERT with no data in the query reads stdin. Without
    // it, the statements came from stdin, so there is no data left.
    let mut no_data = std::io::empty();
    let data: &mut dyn Read = if opts.query.is_some() {
        stdin
    } else {
        &mut no_data
    };
    let result = {
        let mut runner = Runner::new(&opts, &mut log, input.terminal);
        runtime.block_on(runner.run(&stmts, stdout, data))
    };
    match result {
        Ok(()) => 0,
        Err(failure) => {
            log.add("error", &format!("{failure:?}"));
            report_error(stderr, &failure)
        }
    }
}

/// Writes the failure to stderr and returns the exit code. As in
/// `clickhouse-client`, the exit code is the error code modulo 256 when there
/// is an error code.
fn report_error(stderr: &mut dyn Write, failure: &Failure) -> i32 {
    let code = match failure {
        Failure::Hint { message, code } => {
            let _ = writeln!(stderr, "Error: {message}");
            *code
        }
        Failure::Server { code, message } => {
            let mut message = message.clone();
            if let Some(name) = error_name(*code)
                && !message.contains(&format!("({name})"))
            {
                message.push_str(&format!(" ({name})"));
            }
            let _ = writeln!(stderr, "Received exception from server:\n{message}");
            Some(*code)
        }
        Failure::Client { code, message } => {
            let _ = writeln!(stderr, "Error on processing query: {message}");
            Some(*code)
        }
        Failure::Other(message) => {
            let _ = writeln!(stderr, "Error: {message}");
            None
        }
    };
    match code.map(|c| c.rem_euclid(256)) {
        Some(c) if c != 0 => c,
        _ => 1,
    }
}

/// Answers `clickhouse extract-from-config --key <key>`, which
/// `tests/clickhouse-test` runs to read the server config. Only `listen_host`
/// has an answer; for other keys the output is empty, as for a key that is not
/// in the config.
fn extract_from_config(argv: &[String], stdout: &mut dyn Write) -> i32 {
    let mut key = None;
    let mut i = 0;
    while i < argv.len() {
        let a = argv[i].as_str();
        if a == "--key" && i + 1 < argv.len() {
            i += 1;
            key = Some(argv[i].as_str());
        } else if let Some(k) = a.strip_prefix("--key=") {
            key = Some(k);
        }
        i += 1;
    }
    if key == Some("listen_host") && writeln!(stdout, "127.0.0.1").is_err() {
        return 1;
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn extract_listen_host() {
        let mut out = Vec::new();
        let argv = strings(&[
            "extract-from-config",
            "--try",
            "--config",
            "x.xml",
            "--key",
            "listen_host",
        ]);
        assert_eq!(
            run(&argv, &mut std::io::empty(), &mut out, &mut Vec::new()),
            0
        );
        assert_eq!(out, b"127.0.0.1\n");

        out.clear();
        let argv = strings(&["extract-from-config", "--key=tcp_port"]);
        assert_eq!(
            run(&argv, &mut std::io::empty(), &mut out, &mut Vec::new()),
            0
        );
        assert!(out.is_empty());
    }

    #[test]
    fn exit_codes() {
        let mut err = Vec::new();
        let server = Failure::Server {
            code: 60,
            message: "Code: 60. DB::Exception: Unknown table".into(),
        };
        assert_eq!(report_error(&mut err, &server), 60);
        assert!(String::from_utf8_lossy(&err).contains("(UNKNOWN_TABLE)"));
        let wrapped = Failure::Server {
            code: 512,
            message: "Code: 512.".into(),
        };
        assert_eq!(report_error(&mut Vec::new(), &wrapped), 1);
        assert_eq!(
            report_error(&mut Vec::new(), &Failure::Other("x".into())),
            1
        );
    }

    #[test]
    fn no_query_is_an_error() {
        let mut err = Vec::new();
        assert_eq!(
            run(&[], &mut "  \n".as_bytes(), &mut Vec::new(), &mut err),
            1
        );
        assert!(!err.is_empty());
    }

    /// The program is built without TLS, so `--secure` fails with a clear
    /// error before any request, also with `--no-secure` before or after it
    /// (clickhouse-client then uses TLS too).
    #[test]
    fn secure_is_not_supported() {
        for argv in [
            &["--secure", "--query", "SELECT 17"][..],
            &["--no-secure", "-s", "--port", "9440", "-q", "SELECT 17"],
            &["--secure", "--no-secure", "--query", "SELECT 17"],
        ] {
            let mut err = Vec::new();
            let code = run(
                &strings(argv),
                &mut std::io::empty(),
                &mut Vec::new(),
                &mut err,
            );
            let err = String::from_utf8_lossy(&err);
            assert_eq!(code, 1, "{argv:?}: {err}");
            assert!(
                err.starts_with("Error: --secure is not supported: ") && err.lines().count() == 1,
                "{argv:?}: {err}"
            );
        }
    }

    #[test]
    fn comment_only_input_runs_nothing() {
        let mut out = Vec::new();
        let mut err = Vec::new();
        assert_eq!(
            run(&[], &mut "-- nothing\n".as_bytes(), &mut out, &mut err),
            0
        );
        assert!(out.is_empty() && err.is_empty());
    }
}

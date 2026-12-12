//! Tests of `scripts/run-upstream-tests.sh` and
//! `scripts/run-with-real-client.sh`: both must give `tests/clickhouse-test`
//! the same arguments, so that a comparison through the real
//! `clickhouse-client` runs the same tests in the same way. The scripts run
//! with bash, in a copy in a temporary directory, with a fake
//! `tests/clickhouse-test` that prints its arguments and fake `curl` and
//! `cargo` commands; no server is needed.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

const VERSION: &str = "26.10.4.207";

/// The allowlist of the tests: active tests, comments, and known failures of
/// two groups.
const LIST: &str = "\
00001_a
00002_b  # a comment
# a comment line

#-----
# [group-a] A group
# 00003_c  # [group-a]
# 00004_d  # [group-b]
00005_e
";

/// A temporary directory with the scripts, the fake commands and a fake
/// upstream checkout. Removed at the end of the test.
struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let root =
            std::env::temp_dir().join(format!("shim-scripts-{}-{nanos}-{n}", std::process::id()));
        let fixture = Fixture(root);
        let scripts = Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts");
        for name in [
            "run-upstream-tests.sh",
            "run-with-real-client.sh",
            "selectors.sh",
            "fetch-upstream.sh",
            "gen-error-codes.sh",
        ] {
            fixture.write(&format!("runner/scripts/{name}"), "");
            std::fs::copy(
                scripts.join(name),
                fixture.0.join("runner/scripts").join(name),
            )
            .unwrap();
        }
        fixture.write_exe("bin/curl", &format!("#!/bin/sh\necho {VERSION}\n"));
        fixture.write_exe("bin/cargo", "#!/bin/sh\nexit 0\n");
        fixture.write("target/release/clickhouse-test-runner", "");
        fixture.write("upstream/.upstream-ref", &format!("v{VERSION}-stable\n"));
        fixture.write(
            "upstream/tests/clickhouse-test",
            "import sys\nfor a in sys.argv[1:]:\n    print(a)\n",
        );
        for t in ["00001_a", "00002_b", "00003_c", "00004_d", "00005_e"] {
            fixture.write(&format!("upstream/tests/queries/0_stateless/{t}.sql"), "");
        }
        fixture.write("list", LIST);
        fixture
    }

    fn write(&self, path: &str, text: &str) {
        let path = self.0.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn write_exe(&self, path: &str, text: &str) {
        self.write(path, text);
        std::fs::set_permissions(self.0.join(path), std::fs::Permissions::from_mode(0o755))
            .unwrap();
    }

    /// Runs a script with these environment variables, and returns the exit
    /// code, the arguments of `tests/clickhouse-test` (stdout) and stderr.
    fn run(&self, script: &str, env: &[(&str, &str)]) -> (i32, Vec<String>, String) {
        self.run_args(script, &[], env)
    }

    /// Runs a script with these arguments and environment variables, as
    /// [`Fixture::run`].
    fn run_args(
        &self,
        script: &str,
        script_args: &[&str],
        env: &[(&str, &str)],
    ) -> (i32, Vec<String>, String) {
        let path = format!(
            "{}:{}",
            self.0.join("bin").display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let mut cmd = Command::new("bash");
        cmd.arg(self.0.join("runner/scripts").join(script))
            .args(script_args)
            .env("PATH", path)
            .env("UPSTREAM_CLICKHOUSE_DIR", self.0.join("upstream"))
            .env("UPSTREAM_TEST_LIST", self.0.join("list"))
            .env("CARGO_TARGET_DIR", self.0.join("target"))
            .env("REAL_CLICKHOUSE_BINARY", self.0.join("bin/cargo"))
            .env_remove("KNOWN_FAILURES")
            .env_remove("SHARD_INDEX")
            .env_remove("SHARD_TOTAL")
            .env_remove("RETRY_FAILED")
            .env_remove("CLICKHOUSE_HOST")
            .env_remove("CLICKHOUSE_PORT_HTTP")
            .env_remove("GITHUB_ACTIONS");
        for (name, value) in env {
            cmd.env(name, value);
        }
        let out = cmd.output().unwrap();
        (
            out.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&out.stdout)
                .lines()
                .map(str::to_owned)
                .collect(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The arguments for the tests `names`, after the arguments that the
/// scripts give in every run.
fn runner_args(names: &str) -> Vec<String> {
    [
        "--no-stateful",
        "--no-random-settings",
        "--no-random-merge-tree-settings",
        "--dont_retry_failures",
        "--",
        &format!("^({names})\\.(sql|sql\\.j2)$"),
    ]
    .iter()
    .map(|s| s.to_string())
    .collect()
}

#[test]
fn both_scripts_run_the_same_tests_with_the_same_arguments() {
    let fixture = Fixture::new();
    let cases: &[(&[(&str, &str)], &str)] = &[
        (&[], "00001_a|00002_b|00005_e"),
        (&[("KNOWN_FAILURES", "group-a")], "00003_c"),
        (&[("KNOWN_FAILURES", "group-b,group-a")], "00003_c|00004_d"),
        (&[("KNOWN_FAILURES", "all")], "00003_c|00004_d"),
        (&[("SHARD_INDEX", "2"), ("SHARD_TOTAL", "2")], "00002_b"),
        (
            &[("SHARD_INDEX", "1"), ("SHARD_TOTAL", "2")],
            "00001_a|00005_e",
        ),
        (
            &[
                ("KNOWN_FAILURES", "all"),
                ("SHARD_INDEX", "2"),
                ("SHARD_TOTAL", "2"),
            ],
            "00004_d",
        ),
    ];
    for (env, names) in cases {
        for script in ["run-upstream-tests.sh", "run-with-real-client.sh"] {
            let (code, args, err) = fixture.run(script, env);
            assert_eq!(code, 0, "{script} {env:?}: {err}");
            assert_eq!(args, runner_args(names), "{script} {env:?}: {err}");
        }
    }
}

/// A selection with no test, or a bad shard, stops both scripts before
/// `tests/clickhouse-test` runs: with no test names, it runs all tests.
#[test]
fn both_scripts_refuse_an_empty_selection() {
    let fixture = Fixture::new();
    let cases: &[&[(&str, &str)]] = &[
        &[("KNOWN_FAILURES", "no-such-group")],
        &[
            ("KNOWN_FAILURES", "group-a"),
            ("SHARD_INDEX", "2"),
            ("SHARD_TOTAL", "2"),
        ],
        &[("SHARD_INDEX", "3"), ("SHARD_TOTAL", "2")],
        &[("SHARD_INDEX", "x")],
    ];
    for env in cases {
        for script in ["run-upstream-tests.sh", "run-with-real-client.sh"] {
            let (code, args, err) = fixture.run(script, env);
            assert_eq!(
                (code, args.len()),
                (1, 0),
                "{script} {env:?}: {args:?} {err}"
            );
            assert!(err.contains("Error: "), "{script} {env:?}: {err}");
        }
    }
}

/// A fake `tests/clickhouse-test` for `RETRY_FAILED`. Each run prints the
/// results of the file `run-<n>` (first line: the exit code; then
/// `<test> <status>` lines, or `SIGINT` or `SIGTERM` to send that signal to
/// the script only), and writes its test selector to `args-<n>` and the PID
/// of the script (its parent) to `script-pid`.
const FAKE_RUNNER: &str = "\
import os, pathlib, signal, sys
d = pathlib.Path(os.environ['FAKE_RUNS'])
n = len(list(d.glob('args-*')))
(d / f'args-{n}').write_text(sys.argv[-1])
(d / 'script-pid').write_text(str(os.getppid()))
code, *results = (d / f'run-{n}').read_text().splitlines()
for i, line in enumerate(results):
    if line in ('SIGINT', 'SIGTERM'):
        os.kill(os.getppid(), getattr(signal, line))
        continue
    name, status = line.split()
    print(f'[ {i + 1}/ {len(results)}] {name}: [ {status} ] 0.01 sec.')
sys.exit(int(code))
";

/// Runs `run-upstream-tests.sh` with `RETRY_FAILED=retries` on
/// [`FAKE_RUNNER`] with the results `runs`. Returns the exit code, stderr,
/// the number of runs of the fake runner, and the selector of its last run.
fn run_with_retries(
    fixture: &Fixture,
    retries: &str,
    runs: &[&str],
) -> (i32, String, usize, String) {
    fixture.write("upstream/tests/clickhouse-test", FAKE_RUNNER);
    for (n, run) in runs.iter().enumerate() {
        fixture.write(&format!("runs/run-{n}"), run);
    }
    let dir = fixture.0.join("runs");
    let (code, _, err) = fixture.run(
        "run-upstream-tests.sh",
        &[
            ("RETRY_FAILED", retries),
            ("FAKE_RUNS", dir.to_str().unwrap()),
        ],
    );
    let done = std::fs::read_dir(&dir)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("args-")
        })
        .count();
    let last =
        std::fs::read_to_string(dir.join(format!("args-{}", done.max(1) - 1))).unwrap_or_default();
    (code, err, done, last)
}

/// `RETRY_FAILED`: a failed test passes only when a retry reports it OK. A
/// retry that skips it or gives no result for it leaves it failed. A run
/// that stops early (an exit code other than 0 and 1), that gives no result
/// for a selected test, or during which the script gets SIGINT or SIGTERM,
/// is not retried, and the script exits with its code (128 + the signal).
#[test]
fn a_retry_must_report_ok() {
    // (RETRY_FAILED, the runs, the exit code, a text in stderr, the
    // selector of the last run). The selected tests are 00001_a, 00002_b
    // and 00005_e.
    let cases: &[(&str, &[&str], i32, &str, &str)] = &[
        (
            "1",
            &[
                "1\n00001_a FAIL\n00002_b OK\n00005_e OK",
                "0\n00001_a SKIPPED",
            ],
            1,
            "Error: 1 test(s) did not pass on a retry: 00001_a",
            "00001_a",
        ),
        (
            "1",
            &["1\n00001_a FAIL\n00002_b OK\n00005_e OK", "0"],
            1,
            "Error: 1 test(s) did not pass on a retry: 00001_a",
            "00001_a",
        ),
        (
            "2",
            &[
                "1\n00001_a FAIL\n00002_b FAIL\n00005_e OK",
                "1\n00001_a OK\n00002_b FAIL",
                "0\n00002_b OK",
            ],
            0,
            "These tests failed and then passed on a retry: 00001_a 00002_b",
            "00002_b",
        ),
        (
            "1",
            &[
                "1\n00001_a FAIL\n00002_b FAIL\n00005_e OK",
                "1\n00001_a OK\n00002_b FAIL",
            ],
            1,
            "Error: 1 test(s) did not pass on a retry: 00002_b",
            "00001_a|00002_b",
        ),
        (
            "1",
            &["1\n00001_a FAIL\n00002_b OK\n00005_e OK", "0\n00001_a OK"],
            0,
            "These tests failed and then passed on a retry: 00001_a",
            "00001_a",
        ),
        // The first run has no result for 00002_b and 00005_e: a retry of
        // 00001_a cannot make the run pass.
        (
            "1",
            &["1\n00001_a FAIL"],
            1,
            "Error: the run failed (exit code 1) with no result for 2 test(s): 00002_b 00005_e.",
            "00001_a|00002_b|00005_e",
        ),
        (
            "1",
            &["1\n00001_a FAIL\n00005_e SKIPPED"],
            1,
            "with no result for 1 test(s): 00002_b.",
            "00001_a|00002_b|00005_e",
        ),
        // The run stopped early (130: SIGINT; 2: the server died), also
        // with a result for each test.
        (
            "1",
            &["130\n00001_a FAIL"],
            130,
            "Error: the run stopped early (exit code 130).",
            "00001_a|00002_b|00005_e",
        ),
        (
            "1",
            &["2\n00001_a FAIL\n00002_b OK\n00005_e OK"],
            2,
            "Error: the run stopped early (exit code 2).",
            "00001_a|00002_b|00005_e",
        ),
        // A retry that stops early.
        (
            "2",
            &["1\n00001_a FAIL\n00002_b OK\n00005_e OK", "130\n00001_a OK"],
            130,
            "Error: the run stopped early (exit code 130).",
            "00001_a",
        ),
        // A signal to the script only does not reach the real runner (a
        // process group of its own): the run ends, and there is no retry.
        (
            "1",
            &["1\n00001_a FAIL\nSIGINT\n00002_b OK\n00005_e OK"],
            130,
            "Error: the script was interrupted (exit code 130), so there is no retry.",
            "00001_a|00002_b|00005_e",
        ),
        (
            "2",
            &[
                "1\n00001_a FAIL\n00002_b OK\n00005_e OK",
                "0\nSIGTERM\n00001_a OK",
            ],
            143,
            "Error: the script was interrupted (exit code 143), so there is no retry.",
            "00001_a",
        ),
        (
            "2",
            &[
                "1\n00001_a FAIL\n00002_b OK\n00005_e OK",
                "1\nSIGTERM\n00001_a FAIL",
            ],
            143,
            "Error: the script was interrupted (exit code 143), so there is no retry.",
            "00001_a",
        ),
        // Ctrl+C stops tee, and the runner exits with 120 with no FAIL line.
        (
            "1",
            &["120\nSIGINT\n00001_a OK"],
            130,
            "Error: the script was interrupted (exit code 130), so there is no retry.",
            "00001_a|00002_b|00005_e",
        ),
        (
            "1",
            &["0\n00001_a OK\n00002_b OK\n00005_e OK"],
            0,
            "",
            "00001_a|00002_b|00005_e",
        ),
        (
            "1",
            &["1\n00001_a OK"],
            1,
            "Error: the run failed (exit code 1), but no test failed.",
            "00001_a|00002_b|00005_e",
        ),
    ];
    for (retries, runs, code, text, last) in cases {
        let fixture = Fixture::new();
        let (got, err, done, selector) = run_with_retries(&fixture, retries, runs);
        assert_eq!(got, *code, "{runs:?}: {err}");
        assert!(err.contains(text), "{runs:?}: {err}");
        assert_eq!(done, runs.len(), "{runs:?}: {err}");
        assert_eq!(selector, format!("^({last})\\.(sql|sql\\.j2)$"), "{runs:?}");
    }
}

/// A signal between two runs (here: during the check for tests with no
/// result, from a `comm` that signals the script) also stops the retry. The
/// PID comes from the fake runner: the parent of `comm` can be a subshell of
/// the process substitution (bash before 5.2).
#[test]
fn an_interrupt_between_runs_stops_the_retry() {
    let fixture = Fixture::new();
    let comm = std::env::var("PATH")
        .unwrap_or_default()
        .split(':')
        .map(|d| Path::new(d).join("comm"))
        .find(|p| p.is_file())
        .unwrap();
    fixture.write_exe(
        "bin/comm",
        &format!(
            "#!/bin/sh\nkill -INT \"$(cat \"$FAKE_RUNS/script-pid\")\"\nexec {} \"$@\"\n",
            comm.display()
        ),
    );
    let (code, err, done, _) =
        run_with_retries(&fixture, "1", &["1\n00001_a FAIL\n00002_b OK\n00005_e OK"]);
    assert_eq!((code, done), (130, 1), "{err}");
    assert!(
        err.contains("Error: the script was interrupted (exit code 130), so there is no retry."),
        "{err}"
    );
}

/// An allowlisted test with no test file in the checkout runs nothing, so a
/// run with no result for it can pass on a retry. A `.sql.j2` file is a test
/// file.
#[test]
fn a_test_with_no_file_needs_no_result() {
    let fixture = Fixture::new();
    std::fs::remove_file(
        fixture
            .0
            .join("upstream/tests/queries/0_stateless/00005_e.sql"),
    )
    .unwrap();
    let (code, err, done, selector) = run_with_retries(
        &fixture,
        "1",
        &["1\n00001_a FAIL\n00002_b OK", "0\n00001_a OK"],
    );
    assert_eq!((code, done), (0, 2), "{err}");
    assert!(
        err.contains("These tests failed and then passed on a retry: 00001_a"),
        "{err}"
    );
    assert_eq!(selector, "^(00001_a)\\.(sql|sql\\.j2)$");

    let fixture = Fixture::new();
    std::fs::rename(
        fixture
            .0
            .join("upstream/tests/queries/0_stateless/00005_e.sql"),
        fixture
            .0
            .join("upstream/tests/queries/0_stateless/00005_e.sql.j2"),
    )
    .unwrap();
    let (code, err, done, _) = run_with_retries(&fixture, "1", &["1\n00001_a FAIL\n00002_b OK"]);
    assert_eq!((code, done), (1, 1), "{err}");
    assert!(
        err.contains("with no result for 1 test(s): 00005_e."),
        "{err}"
    );
}

/// The run script takes the tests of the server's release tag: it ends with
/// `-stable`, or with `-lts` for a release of an LTS branch. Any other ref
/// stops it, unless `ALLOW_VERSION_MISMATCH` is 1.
#[test]
fn the_version_check_takes_a_stable_or_an_lts_tag() {
    let fixture = Fixture::new();
    let all = runner_args("00001_a|00002_b|00005_e");
    for (upstream_ref, allow, code) in [
        (format!("v{VERSION}-stable"), "0", 0),
        (format!("v{VERSION}-lts"), "0", 0),
        ("v26.10.4.208-lts".to_owned(), "0", 1),
        ("v26.10.4.2-stable".to_owned(), "0", 1),
        (format!("v{VERSION}-testing"), "0", 1),
        (format!("v{VERSION}"), "0", 1),
        ("master".to_owned(), "0", 1),
        ("master".to_owned(), "1", 0),
    ] {
        fixture.write("upstream/.upstream-ref", &format!("{upstream_ref}\n"));
        let (got, args, err) = fixture.run(
            "run-upstream-tests.sh",
            &[("ALLOW_VERSION_MISMATCH", allow)],
        );
        assert_eq!(got, code, "{upstream_ref}: {err}");
        if code == 0 {
            assert_eq!(args, all, "{upstream_ref}: {err}");
        } else {
            assert!(args.is_empty(), "{upstream_ref}: {args:?}");
            assert!(
                err.contains(&format!(
                    "Error: the server is {VERSION}, but the upstream tests are {upstream_ref}."
                )),
                "{upstream_ref}: {err}"
            );
        }
    }
}

/// `fetch-upstream.sh <version>` checks out the release tag of the version,
/// `-stable` or `-lts`, and any other argument as a ref. The upstream
/// repository is a local Git repository with three commits: the tags
/// `v24.8.14.39-lts` and `v26.10.4.207-stable`, and the branch `master`.
#[test]
fn fetch_selects_the_release_tag_of_a_version() {
    let fixture = Fixture::new();
    let git = |dir: &Path, args: &[&str]| {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@example.com")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@example.com")
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?}: {out:?}");
    };
    let remote = fixture.0.join("remote");
    std::fs::create_dir_all(&remote).unwrap();
    git(&remote, &["init", "-q", "-b", "master"]);
    for (n, tag) in [
        (1, Some("v24.8.14.39-lts")),
        (2, Some("v26.10.4.207-stable")),
        (3, None),
    ] {
        fixture.write("remote/tests/clickhouse-test", &format!("commit {n}\n"));
        fixture.write(
            "remote/src/Common/ErrorCodes.cpp",
            &format!("    M({n}, ERROR_{n}) \\\n"),
        );
        git(&remote, &["add", "-A"]);
        git(&remote, &["commit", "-q", "-m", &format!("commit {n}")]);
        if let Some(tag) = tag {
            git(&remote, &["tag", "-a", "-m", tag, tag]);
        }
    }
    let url = format!("file://{}", remote.display());
    std::fs::create_dir_all(fixture.0.join("runner/src")).unwrap();
    for (arg, upstream_ref, commit) in [
        ("24.8.14.39", "v24.8.14.39-lts", 1),
        ("26.10.4.207", "v26.10.4.207-stable", 2),
        ("v24.8.14.39-lts", "v24.8.14.39-lts", 1),
        ("master", "master", 3),
    ] {
        let checkout = fixture.0.join(format!("checkout-{arg}"));
        let (code, _, err) = fixture.run_args(
            "fetch-upstream.sh",
            &[arg],
            &[
                ("UPSTREAM_REPO_URL", &url),
                ("UPSTREAM_CLICKHOUSE_DIR", checkout.to_str().unwrap()),
                ("GIT_CONFIG_GLOBAL", "/dev/null"),
                ("GIT_CONFIG_NOSYSTEM", "1"),
            ],
        );
        assert_eq!(code, 0, "{arg}: {err}");
        let read = |path: &str| std::fs::read_to_string(checkout.join(path)).unwrap();
        assert_eq!(read(".upstream-ref"), format!("{upstream_ref}\n"), "{arg}");
        assert_eq!(
            read("tests/clickhouse-test"),
            format!("commit {commit}\n"),
            "{arg}"
        );
        let codes = std::fs::read_to_string(fixture.0.join("runner/src/errorcodes.rs")).unwrap();
        assert!(
            codes.contains(&format!("from ClickHouse {upstream_ref};"))
                && codes.contains(&format!("(\"ERROR_{commit}\", {commit}),")),
            "{arg}: {codes}"
        );
    }
    let checkout = fixture.0.join("checkout-none");
    let (code, _, err) = fixture.run_args(
        "fetch-upstream.sh",
        &["24.8.14.40"],
        &[
            ("UPSTREAM_REPO_URL", &url),
            ("UPSTREAM_CLICKHOUSE_DIR", checkout.to_str().unwrap()),
            ("GIT_CONFIG_GLOBAL", "/dev/null"),
            ("GIT_CONFIG_NOSYSTEM", "1"),
        ],
    );
    assert_eq!(code, 1, "{err}");
    assert!(
        err.contains("Error: no release tag v24.8.14.40-stable or v24.8.14.40-lts in "),
        "{err}"
    );
    assert!(!checkout.join(".upstream-ref").exists());

    let checkout = fixture.0.join("checkout-no-remote");
    let no_remote = format!("file://{}", fixture.0.join("no-such-remote").display());
    let (code, _, err) = fixture.run_args(
        "fetch-upstream.sh",
        &["24.8.14.39"],
        &[
            ("UPSTREAM_REPO_URL", &no_remote),
            ("UPSTREAM_CLICKHOUSE_DIR", checkout.to_str().unwrap()),
            ("GIT_CONFIG_GLOBAL", "/dev/null"),
            ("GIT_CONFIG_NOSYSTEM", "1"),
        ],
    );
    assert_eq!(code, 1, "{err}");
    assert!(
        err.contains(&format!("Error: cannot list the tags of {no_remote}.")),
        "{err}"
    );
    assert!(!checkout.join(".upstream-ref").exists());
}

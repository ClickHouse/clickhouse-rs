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
        let path = format!(
            "{}:{}",
            self.0.join("bin").display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let mut cmd = Command::new("bash");
        cmd.arg(self.0.join("runner/scripts").join(script))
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

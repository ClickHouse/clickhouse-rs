#!/usr/bin/env bash
# Runs the allowlisted upstream ClickHouse SQL tests through clickhouse-rs.
#
# Usage: scripts/run-upstream-tests.sh [<extra tests/clickhouse-test arguments>...]
#
# See ../README.md for the environment variables.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUNNER_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

UPSTREAM_CLICKHOUSE_DIR="${UPSTREAM_CLICKHOUSE_DIR:-${RUNNER_DIR}/.upstream/ClickHouse}"
UPSTREAM_TEST_LIST="${UPSTREAM_TEST_LIST:-${RUNNER_DIR}/allowlist.txt}"

# shellcheck source=selectors.sh
source "${SCRIPT_DIR}/selectors.sh"

if [[ ! -f "${UPSTREAM_CLICKHOUSE_DIR}/tests/clickhouse-test" ]]; then
  echo "Error: ${UPSTREAM_CLICKHOUSE_DIR}/tests/clickhouse-test not found." >&2
  echo "Run ${SCRIPT_DIR}/fetch-upstream.sh, or set UPSTREAM_CLICKHOUSE_DIR to a checkout of ClickHouse/ClickHouse." >&2
  exit 1
fi

# tests/clickhouse-test gives the client `--database` itself. With
# CLICKHOUSE_DATABASE set, it gives it two times, and every test fails.
unset CLICKHOUSE_DATABASE

# The server and the tests must be of the same release: the `.reference`
# files of another release do not match the output of the server.
upstream_ref="$(cat "${UPSTREAM_CLICKHOUSE_DIR}/.upstream-ref" 2>/dev/null || echo unknown)"
server_host="${CLICKHOUSE_HOST:-localhost}"
server_url="http"'://'"${server_host}:${CLICKHOUSE_PORT_HTTP:-8123}/"
if ! server_version="$(curl -fsS --data-binary 'SELECT version()' "${server_url}")"; then
  echo "Error: cannot get the server version from ${server_url}. Start the server first." >&2
  exit 1
fi
# The release tag of a version ends with -stable, or with -lts on an LTS
# branch (fetch-upstream.sh).
if [[ "${upstream_ref}" != "v${server_version}-stable" && "${upstream_ref}" != "v${server_version}-lts" &&
      "${ALLOW_VERSION_MISMATCH:-0}" != "1" ]]; then
  echo "Error: the server is ${server_version}, but the upstream tests are ${upstream_ref}." >&2
  echo "Start the server of version $("${SCRIPT_DIR}/pinned-version.sh") (see \"Run the tests locally\" in ${RUNNER_DIR}/README.md) and run ${SCRIPT_DIR}/fetch-upstream.sh," >&2
  echo "or set ALLOW_VERSION_MISMATCH=1 to run anyway." >&2
  exit 1
fi
echo "Server ${server_version}, upstream tests ${upstream_ref}" >&2

# Read the allowlist, or with KNOWN_FAILURES its known failures
# (selectors.sh).
read_test_list

# Upstream renames and removes tests. A name that selects no test file runs
# nothing and fails nothing, so report it.
missing=()
for t in "${tests[@]}"; do
  if [[ ! -e "${UPSTREAM_CLICKHOUSE_DIR}/tests/queries/0_stateless/${t}.sql" &&
        ! -e "${UPSTREAM_CLICKHOUSE_DIR}/tests/queries/0_stateless/${t}.sql.j2" ]]; then
    missing+=("${t}")
  fi
done
if [[ ${#missing[@]} -gt 0 ]]; then
  msg="${#missing[@]} allowlisted test(s) are not in the upstream checkout (${upstream_ref}): ${missing[*]}"
  if [[ -n "${GITHUB_ACTIONS:-}" ]]; then echo "::warning::${msg}"; else echo "Warning: ${msg}" >&2; fi
fi

# Keep the shard SHARD_INDEX of SHARD_TOTAL, and stop when no test is left
# (selectors.sh).
shard_tests

# Build the shim. tests/clickhouse-test calls `clickhouse` and
# `clickhouse-client`; both names go to the same binary.
cargo build --release --quiet --manifest-path "${RUNNER_DIR}/Cargo.toml"
target_dir="${CARGO_TARGET_DIR:-${RUNNER_DIR}/target}"
BIN_DIR="${RUNNER_DIR}/.bin"
mkdir -p "${BIN_DIR}"
cp -f "${target_dir}/release/clickhouse-test-runner" "${BIN_DIR}/clickhouse"
ln -sf clickhouse "${BIN_DIR}/clickhouse-client"

export PATH="${BIN_DIR}:${PATH}"
if [[ -n "${CLICKHOUSE_CLIENT_CLI_LOG:-}" ]]; then
  mkdir -p "$(dirname "${CLICKHOUSE_CLIENT_CLI_LOG}")"
  export CLICKHOUSE_CLIENT_CLI_LOG
fi

build_selectors "${tests[@]}"

cd "${UPSTREAM_CLICKHOUSE_DIR}"
runner=("${upstream_runner[@]}")

retries="${RETRY_FAILED:-0}"
if ! [[ "${retries}" =~ ^[0-9]+$ ]]; then
  echo "Error: RETRY_FAILED must be a number of retries (got: '${retries}')." >&2
  exit 1
fi
if (( retries == 0 )); then
  exec "${runner[@]}" "$@" -- "${selectors[@]}"
fi

# RETRY_FAILED=<n>: run the failed tests again, at most n times. A test that
# passes on a retry is reported as a warning; a test that does not report OK
# on a retry (it fails, is skipped, or has no result) stays failed, and fails
# the run. A retry replaces a failed result only: a run that stops early, or
# that gives no result for a selected test, is not retried, and neither is a
# run after an interrupt of the script. Use it only for a known client bug
# that makes random tests fail; do not use it to grow or check the allowlist.

# A signal to this script does not reach the runner: tests/clickhouse-test
# moves to a process group of its own when it starts, so also Ctrl+C (SIGINT
# to the process group of the terminal) does not reach it after its start.
# (Ctrl+C stops tee, and the runner exits with 120 at its next write.) After
# SIGINT or SIGTERM, the script waits for the current run to end, starts no
# other run, and exits with 128 + the signal number.
interrupted=0
trap 'interrupted=130' INT
trap 'interrupted=143' TERM

stop_if_interrupted() {
  if (( interrupted != 0 )); then
    echo "Error: the script was interrupted (exit code ${interrupted}), so there is no retry. See the output above." >&2
    exit "${interrupted}"
  fi
}

# run_attempt <log> runs the runner on the current selectors and sets
# attempt_status, attempt_failed and attempt_passed.
run_attempt() {
  local log="$1" t
  shift
  stop_if_interrupted
  set +e
  "${runner[@]}" --max-failures-chain 1000000 "$@" -- "${selectors[@]}" 2>&1 | tee "${log}"
  attempt_status=${PIPESTATUS[0]}
  set -e
  attempt_failed=()
  while IFS= read -r t; do
    attempt_failed+=("${t}")
  done < <(sed -nE 's/^\[[ 0-9]+\/[ 0-9]+\] ([^ :]+): +\[ FAIL \].*/\1/p' "${log}" | sort -u)
  attempt_passed="$(sed -nE 's/^\[[ 0-9]+\/[ 0-9]+\] ([^ :]+): +\[ OK \].*/\1/p' "${log}" | sort -u | tr '\n' ' ')"
}

# result_names <log> prints the tests with a result of any status (OK, FAIL,
# SKIPPED, UNKNOWN, NOT_FAILED) in the log, one per line.
result_names() {
  sed -nE 's/^\[[ 0-9]+\/[ 0-9]+\] ([^ :]+): +\[ [A-Z_]+ \].*/\1/p' "$1"
}

# stop_if_stopped_early: tests/clickhouse-test exits with 1 when tests
# failed. Each other code that is not 0 means that the run stopped before its
# end (2: the server died, 3: the time limit, 4: the failure limit, 5: a
# failed liveness check, 128 + N: signal N; 120: Python could not write its
# output, for example after tee stopped). The tests that did not run have no
# result, and a retry runs only the failed tests, so the script exits with
# that code.
stop_if_stopped_early() {
  stop_if_interrupted
  if (( attempt_status != 0 && attempt_status != 1 )); then
    echo "Error: the run stopped early (exit code ${attempt_status}). A retry runs only the failed tests, so there is no retry. See the output above." >&2
    exit "${attempt_status}"
  fi
}

log="$(mktemp)"
trap 'rm -f "${log}"' EXIT
runner_args=("$@")
run_attempt "${log}" "${runner_args[@]}"
stop_if_stopped_early
if (( attempt_status != 0 )) && [[ ${#attempt_failed[@]} -eq 0 ]]; then
  echo "Error: the run failed (exit code ${attempt_status}), but no test failed. See the output above." >&2
  exit "${attempt_status}"
fi
# Each selected test that has a test file must have a result in a failed
# first run: a retry cannot give a result to a test that did not run. A first
# run that passes is taken as it is, as with RETRY_FAILED=0. (The current
# directory is the upstream checkout.)
if (( attempt_status != 0 )); then
  no_result=()
  while IFS= read -r t; do
    no_result+=("${t}")
  done < <(LC_ALL=C comm -23 \
    <(for t in "${tests[@]}"; do
        if [[ -e "tests/queries/0_stateless/${t}.sql" || -e "tests/queries/0_stateless/${t}.sql.j2" ]]; then
          printf '%s\n' "${t}"
        fi
      done | LC_ALL=C sort -u) \
    <(result_names "${log}" | LC_ALL=C sort -u))
  if [[ ${#no_result[@]} -gt 0 ]]; then
    echo "Error: the run failed (exit code ${attempt_status}) with no result for ${#no_result[@]} test(s): ${no_result[*]}. A retry runs only the failed tests, so there is no retry. (With RETRY_FAILED, do not give runner arguments that leave out tests, for example --no-sequential.)" >&2
    exit "${attempt_status}"
  fi
fi
# The failed tests that did not report OK on a retry yet.
pending=("${attempt_failed[@]}")
passed_on_retry=""
attempt=0
while (( ${#pending[@]} > 0 && attempt < retries )); do
  attempt=$(( attempt + 1 ))
  echo "Retry ${attempt}/${retries}: ${#pending[@]} failed test(s): ${pending[*]}" >&2
  build_selectors "${pending[@]}"
  run_attempt "${log}" "${runner_args[@]}"
  stop_if_stopped_early
  still_failed=()
  for t in "${pending[@]}"; do
    if [[ " ${attempt_passed} " == *" ${t} "* ]]; then
      passed_on_retry="${passed_on_retry}${t} "
    else
      still_failed+=("${t}")
    fi
  done
  pending=("${still_failed[@]}")
done
stop_if_interrupted

if [[ -n "${passed_on_retry}" ]]; then
  msg="These tests failed and then passed on a retry: ${passed_on_retry}"
  if [[ -n "${GITHUB_ACTIONS:-}" ]]; then echo "::warning::${msg}"; else echo "Warning: ${msg}" >&2; fi
fi
if [[ ${#pending[@]} -gt 0 ]]; then
  echo "Error: ${#pending[@]} test(s) did not pass on a retry: ${pending[*]}" >&2
  if (( attempt_status != 0 )); then exit "${attempt_status}"; fi
  exit 1
fi
exit "${attempt_status}"

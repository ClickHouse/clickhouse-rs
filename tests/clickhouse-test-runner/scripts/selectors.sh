# Sourced by run-upstream-tests.sh and run-with-real-client.sh, so that both
# select the same tests and run tests/clickhouse-test with the same arguments:
# a comparison with the real clickhouse-client must run the same tests in the
# same way.

# The command of tests/clickhouse-test, to run in the upstream checkout.
# --dont_retry_failures: by default the runner runs a failed test again when
# its output has one of its MESSAGES_TO_RETRY (for example "No such file or
# directory"), and reports a pass as OK. RETRY_FAILED of run-upstream-tests.sh
# is the only retry here.
upstream_runner=(python3 tests/clickhouse-test --no-stateful --no-random-settings
  --no-random-merge-tree-settings --dont_retry_failures)

# read_test_list sets the array `tests` to the tests of UPSTREAM_TEST_LIST:
# one test name per line; '#' starts a comment.
#
# With KNOWN_FAILURES, it reads the known failures instead: the comment lines
# `# <test>  # [<id>]` of the groups in KNOWN_FAILURES (comma-separated IDs,
# or `all`). Use it to check whether a fix makes the tests of a group pass.
read_test_list() {
  tests=()
  local line
  if [[ -n "${KNOWN_FAILURES:-}" ]]; then
    while IFS= read -r line || [[ -n "${line}" ]]; do
      if [[ "${line}" =~ ^#[[:space:]]*([A-Za-z0-9_.-]+)[[:space:]]+#[[:space:]]*\[([a-z0-9-]+)\] ]]; then
        if [[ "${KNOWN_FAILURES}" == "all" || ",${KNOWN_FAILURES}," == *",${BASH_REMATCH[2]},"* ]]; then
          tests+=("${BASH_REMATCH[1]}")
        fi
      fi
    done < "${UPSTREAM_TEST_LIST}"
    echo "Selected ${#tests[@]} known failure(s) of ${KNOWN_FAILURES} from ${UPSTREAM_TEST_LIST}" >&2
  else
    while IFS= read -r line || [[ -n "${line}" ]]; do
      line="${line%%#*}"
      line="${line#"${line%%[![:space:]]*}"}"
      line="${line%"${line##*[![:space:]]}"}"
      [[ -z "${line}" ]] && continue
      tests+=("${line}")
    done < "${UPSTREAM_TEST_LIST}"
    echo "Selected ${#tests[@]} test(s) from ${UPSTREAM_TEST_LIST}" >&2
  fi
}

# shard_tests keeps the tests of shard SHARD_INDEX of SHARD_TOTAL round-robin
# shards (default: 1 of 1): the tests at positions i where
# i % SHARD_TOTAL == SHARD_INDEX - 1. Then it stops the script when no test
# is left, because tests/clickhouse-test runs ALL tests when it gets no test
# names.
shard_tests() {
  local index="${SHARD_INDEX:-1}" total="${SHARD_TOTAL:-1}" i
  if ! [[ "${total}" =~ ^[1-9][0-9]*$ && "${index}" =~ ^[1-9][0-9]*$ ]] || (( index > total )); then
    echo "Error: SHARD_INDEX and SHARD_TOTAL must be positive integers with SHARD_INDEX <= SHARD_TOTAL (got: ${index}/${total})." >&2
    exit 1
  fi
  if (( total > 1 )); then
    local sharded=()
    for i in "${!tests[@]}"; do
      if (( i % total == index - 1 )); then
        sharded+=("${tests[$i]}")
      fi
    done
    tests=("${sharded[@]}")
    echo "Shard ${index}/${total}: ${#tests[@]} test(s)" >&2
  fi
  if [[ ${#tests[@]} -eq 0 ]]; then
    echo "Error: no tests selected from ${UPSTREAM_TEST_LIST}. Refusing to run the full upstream suite." >&2
    exit 1
  fi
}

# build_selectors <test>... sets the array `selectors` to anchored regular
# expressions that select exactly the given tests.
#
# tests/clickhouse-test reads each test argument as a regular expression and
# selects every file that it matches anywhere in the name, so `00396_uuid`
# would also select `00396_uuid_v7`. An anchored alternation selects exactly
# the listed tests, and is much faster than one expression per test. Linux
# limits one argument to 128 KiB, so the alternation is split into several
# arguments of at most selector_max_bytes.
selector_max_bytes=65536

build_selectors() {
  selectors=()
  local chunk="" t
  for t in "$@"; do
    t="${t//./\\.}"
    if [[ -n "${chunk}" && $(( ${#chunk} + ${#t} + 32 )) -gt ${selector_max_bytes} ]]; then
      selectors+=("^(${chunk})\\.(sql|sql\\.j2)\$")
      chunk=""
    fi
    chunk="${chunk:+${chunk}|}${t}"
  done
  if [[ -n "${chunk}" ]]; then
    selectors+=("^(${chunk})\\.(sql|sql\\.j2)\$")
  fi
}

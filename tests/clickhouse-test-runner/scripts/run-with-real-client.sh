#!/usr/bin/env bash
# Runs upstream tests through the REAL clickhouse-client, not through
# clickhouse-rs. Use it as the reference when you triage a failure: if a test
# fails here too, the cause is the environment (server config, missing
# cluster, ...), not clickhouse-rs or the shim.
#
# Usage: scripts/run-with-real-client.sh [<extra tests/clickhouse-test arguments>...]
#
# It selects the tests as run-upstream-tests.sh does (UPSTREAM_CLICKHOUSE_DIR,
# UPSTREAM_TEST_LIST, KNOWN_FAILURES, SHARD_INDEX, SHARD_TOTAL), and runs
# tests/clickhouse-test with the same arguments (selectors.sh), so that both
# run the same tests in the same way. It has no RETRY_FAILED.
#
# By default it runs clickhouse-client in the server container with `docker
# exec`; CLICKHOUSE_CONTAINER is the name of the container (default:
# clickhouse-rs-clickhouse-server, the name in step 1 of "Run the tests
# locally" in ../README.md). With REAL_CLICKHOUSE_BINARY set to a `clickhouse`
# binary of the same version, it runs that binary on this machine instead.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUNNER_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

UPSTREAM_CLICKHOUSE_DIR="${UPSTREAM_CLICKHOUSE_DIR:-${RUNNER_DIR}/.upstream/ClickHouse}"
UPSTREAM_TEST_LIST="${UPSTREAM_TEST_LIST:-${RUNNER_DIR}/allowlist.txt}"
CLICKHOUSE_CONTAINER="${CLICKHOUSE_CONTAINER:-clickhouse-rs-clickhouse-server}"

# See run-upstream-tests.sh.
unset CLICKHOUSE_DATABASE

# shellcheck source=selectors.sh
source "${SCRIPT_DIR}/selectors.sh"
read_test_list
shard_tests
build_selectors "${tests[@]}"

BIN_DIR="${RUNNER_DIR}/.bin-real-client"
mkdir -p "${BIN_DIR}"
if [[ -n "${REAL_CLICKHOUSE_BINARY:-}" ]]; then
  ln -sf "$(cd "$(dirname "${REAL_CLICKHOUSE_BINARY}")" && pwd)/$(basename "${REAL_CLICKHOUSE_BINARY}")" "${BIN_DIR}/clickhouse"
else
  if ! docker exec "${CLICKHOUSE_CONTAINER}" clickhouse-client --query "SELECT 1" > /dev/null; then
    echo "Error: cannot run clickhouse-client in container '${CLICKHOUSE_CONTAINER}'. Set CLICKHOUSE_CONTAINER or REAL_CLICKHOUSE_BINARY." >&2
    exit 1
  fi
  # A clickhouse binary that forwards to the real one in the container.
  rm -f "${BIN_DIR}/clickhouse"
  cat > "${BIN_DIR}/clickhouse" <<WRAPPER
#!/usr/bin/env bash
if [[ "\${1:-}" == "extract-from-config" ]]; then
  for a in "\$@"; do
    [[ "\$a" == "listen_host" || "\$a" == "--key=listen_host" ]] && echo 127.0.0.1
  done
  exit 0
fi
args=()
for a in "\$@"; do
  case "\$a" in
    # The runner's host, port and log file are paths and ports on this machine.
    client|--host=*|--port=*|--client_logs_file=*) ;;
    *) args+=("\$a") ;;
  esac
done
exec docker exec -i "${CLICKHOUSE_CONTAINER}" clickhouse-client "\${args[@]}"
WRAPPER
  chmod +x "${BIN_DIR}/clickhouse"
fi
ln -sf clickhouse "${BIN_DIR}/clickhouse-client"

export PATH="${BIN_DIR}:${PATH}"
cd "${UPSTREAM_CLICKHOUSE_DIR}"
exec "${upstream_runner[@]}" "$@" -- "${selectors[@]}"

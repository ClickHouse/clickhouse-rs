# clickhouse-test-runner

This harness runs the ClickHouse core SQL tests
([`tests/queries/0_stateless`](https://github.com/ClickHouse/ClickHouse/tree/master/tests/queries/0_stateless))
through clickhouse-rs.

The upstream test runner
([`tests/clickhouse-test`](https://github.com/ClickHouse/ClickHouse/blob/master/tests/clickhouse-test))
runs each `.sql` test through `clickhouse-client` and compares the output with
the `.reference` file of the test. This harness is a small Rust program that
imitates `clickhouse-client` well enough for the runner to drive it without
changes: the same flags, the same stdin and `--query` behavior, and the
`extract-from-config` shortcut.

The program sends every statement through clickhouse-rs, over HTTP (the only
protocol of clickhouse-rs). It reads each result with `Query::fetch_native()`
and the public `clickhouse::native` API: the client parses the type of each
column into a `DataTypeNode` and decodes the values into the program's own
dynamic `Value` type, which implements the public `Decode` trait. The program
then writes the values as `TabSeparated` text, directed by the column types.
Thus a test passes only when clickhouse-rs parses every type name and decodes
every value correctly.

It is a port of the
[Go](https://github.com/ClickHouse/clickhouse-go/tree/main/tests/clickhouse-test-runner)
harness, which is a port of the
[Java](https://github.com/ClickHouse/clickhouse-java/tree/main/tests/clickhouse-client)
and [JavaScript](https://github.com/ClickHouse/clickhouse-js/tree/main/tests/clickhouse-test-runner)
harnesses.

The program is a Cargo package of its own (with its own workspace, lock file
and `target/` directory). It is not a member of the root workspace and not
part of the published `clickhouse` crate. Its `Cargo.lock` is in git, so CI
and local runs use the same dependency versions (for example `chrono-tz`,
whose time zone data changes the rendering of `DateTime` values). To update
the dependencies, run `cargo update` in this directory and commit the lock
file.

## Run the tests locally

You need Rust, Python 3 with `jinja2`, Docker, `git` and `curl`.

1. Start the pinned ClickHouse server. The version is in
   [`clickhouse-version`](clickhouse-version):

   ```bash
   docker run -d --name clickhouse-rs-clickhouse-server -p 8123:8123 -p 9000:9000 \
     --hostname "$(hostname)" \
     --ulimit nofile=262144:262144 -e CLICKHOUSE_SKIP_USER_SETUP=1 \
     "clickhouse/clickhouse-server:$(tests/clickhouse-test-runner/scripts/pinned-version.sh)"
   ```

   The server gets the host name of the machine that runs the tests:
   `tests/clickhouse-test` replaces its own host name with `localhost` in
   the output of each test, and some `.reference` files have `localhost` for
   `hostName()`.

   This is the stock server configuration, as in CI. With
   `CLICKHOUSE_SKIP_USER_SETUP=1`, the `default` user of the image's
   `users.xml` has network access, access management and named-collection
   control; tests create users, roles and named collections. Do not use
   `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1` instead: then the image replaces
   the user with one that has no named-collection control, and more tests
   fail. Do not use the `docker-compose.yml` of the repository either: it
   replaces the server configuration with a small one for the client tests.

2. Get the upstream tests of the same version:

   ```bash
   tests/clickhouse-test-runner/scripts/fetch-upstream.sh
   ```

   The script checks out the release tag of the pinned version (for example
   `v26.10.4.207-stable`, or `v<version>-lts` for a release of an LTS
   branch) into `.upstream/ClickHouse`, sparse and shallow.
   The `.reference` files of that tag were made by the same server build. The
   script also generates `src/errorcodes.rs` from the same checkout. To try
   another version, give it as the argument (`fetch-upstream.sh 26.11.1.10`),
   and start the server of that version.

   The run script stops when the server and the tests are of different
   versions, because then the `.reference` files do not match. Set
   `ALLOW_VERSION_MISMATCH=1` to run anyway.

3. Run the allowlisted tests:

   ```bash
   pip install jinja2
   tests/clickhouse-test-runner/scripts/run-upstream-tests.sh -j 8
   ```

The script builds the program (`cargo build --release`), copies it to
`.bin/clickhouse` (with a `clickhouse-client` symlink), puts `.bin` first in
`PATH` for the runner only, and starts `tests/clickhouse-test`. It gives the
runner `--no-stateful --no-random-settings --no-random-merge-tree-settings`;
other arguments go to the runner after these. For example, to run one test
(also a test that is not in the allowlist):

```bash
UPSTREAM_TEST_LIST=<(echo 00007_array) tests/clickhouse-test-runner/scripts/run-upstream-tests.sh
```

The runner writes the output of a failed test next to the test, in
`tests/clickhouse-test-runner/.upstream/ClickHouse/tests/queries/0_stateless/`
(`<test>.stdout`, `.stderr` and `.diff`).

The unit tests of the harness need no server. The live tests compare the
output of the program with the server's own `TabSeparated` output, and need
the server of step 1. A live test that makes a table gives it a name of its
own run, and drops only that table, so that two runs can use one server:

```bash
(cd tests/clickhouse-test-runner && cargo test)
(cd tests/clickhouse-test-runner && CLICKHOUSE_TEST_RUNNER_LIVE=1 cargo test)
```

To run one query through the program (from the root of the repository):

```bash
cargo run --manifest-path tests/clickhouse-test-runner/Cargo.toml -- -q "SELECT 1"
```

### Environment variables

Relative paths in this table are relative to `tests/clickhouse-test-runner/`.

| Variable | Default | Description |
|---|---|---|
| `UPSTREAM_CLICKHOUSE_DIR` | `.upstream/ClickHouse` | The checkout of `ClickHouse/ClickHouse`. |
| `UPSTREAM_REPO_URL` | the `ClickHouse/ClickHouse` repository on GitHub | For `fetch-upstream.sh`: the repository to fetch from. |
| `UPSTREAM_TEST_LIST` | `allowlist.txt` | The file with the tests to run. |
| `SHARD_INDEX`, `SHARD_TOTAL` | `1`, `1` | Run only shard `SHARD_INDEX` of `SHARD_TOTAL` round-robin shards of the list. |
| `KNOWN_FAILURES` | (none) | Run the known failures of these groups (comma-separated IDs, or `all`) instead of the allowlist. |
| `RETRY_FAILED` | `0` | Run the failed tests again, at most this many times. A test that passes on a retry is a warning. A test that does not report `OK` on a retry (it fails, is skipped, or has no result) stays failed. A run that stops early (an exit code other than 0 and 1, for example 2 when the server died), or a failed run that gives no result for a selected test, is not retried: the script exits with its code. After SIGINT or SIGTERM to the script, it starts no other run and exits with 128 + the signal. After its start, `tests/clickhouse-test` is in a process group of its own and the signal does not reach it, so a signal to the script alone waits for the current run to end; after Ctrl+C, `tee` stops, and the run ends at the next output of the runner (when its current test ends). With it, do not give runner arguments that leave out tests (for example `--no-sequential`). Do not use it to grow or check the allowlist. |
| `CLICKHOUSE_CLIENT_CLI_LOG` | (none) | A file. Each invocation of the program adds its arguments (the `--password` value hidden), statements and errors to it. |
| `CLICKHOUSE_HOST` | `localhost` | The server host, for the runner and for the version check. |
| `CLICKHOUSE_PORT_TCP`, `CLICKHOUSE_PORT_HTTP` | `9000`, `8123` | The ports of the server. The runner gives `--port=$CLICKHOUSE_PORT_TCP`; the program uses `CLICKHOUSE_PORT_HTTP` for it. |
| `ALLOW_VERSION_MISMATCH` | `0` | `1`: run also when the server and the upstream tests are of different versions. |
| `CLICKHOUSE_TEST_RUNNER_LIVE` | (none) | `1`: `cargo test` also runs the live tests (they need the server). |
| `CLICKHOUSE_CONTAINER` | `clickhouse-rs-clickhouse-server` | For `run-with-real-client.sh`: the server container for `docker exec`. |
| `REAL_CLICKHOUSE_BINARY` | (none) | For `run-with-real-client.sh`: a `clickhouse` binary to use instead of `docker exec`. |

The scripts unset `CLICKHOUSE_DATABASE`: with it, the runner gives the client
`--database` two times, and every test fails.

## The allowlist

[`allowlist.txt`](allowlist.txt) lists the tests that pass reliably, one test
name (the file name without `.sql`) per line. `#` starts a comment. The script
gives the runner anchored regular expressions, so each name selects exactly
one test. (The runner itself matches each name as a substring, so
`00396_uuid` would also select `00396_uuid_v7`.)

The file has two kinds of lines:

| Line | Meaning |
|---|---|
| `00001_select_1` | The test runs. |
| `# 00007_array  # [type-nothing]` | A **known failure**: the test does not run, because of a bug in clickhouse-rs or a gap in the shim. The ID in brackets names the group. The line is under the header of its group, in the known-failure part at the end of the file; the header describes the bug and gives a small reproduction. |

To run the known failures of one or more groups, for example to check a fix:

```bash
KNOWN_FAILURES=type-nothing tests/clickhouse-test-runner/scripts/run-upstream-tests.sh
KNOWN_FAILURES=all tests/clickhouse-test-runner/scripts/run-upstream-tests.sh
```

When a fix makes the tests of a group pass, remove the `# ` at the start and
the `# [<id>]` at the end of their lines. When all tests of a group pass,
remove the group header. A test can fail for more than one cause; it is in
the group of the first cause.

### Grow the allowlist

1. Run the candidate tests through the harness. To try all `.sql` tests:

   ```bash
   ls tests/clickhouse-test-runner/.upstream/ClickHouse/tests/queries/0_stateless \
     | sed -nE 's/\.sql(\.j2)?$//p' | sort -u > /tmp/candidates.txt
   UPSTREAM_TEST_LIST=/tmp/candidates.txt \
     tests/clickhouse-test-runner/scripts/run-upstream-tests.sh -j 8 --no-long --timeout 120 \
       --max-failures-chain 1000000 | tee /tmp/run.log
   ```

   `--max-failures-chain` turns off a limit of the runner: by default it
   stops after 20 failures in a row, which a list of failing tests reaches at
   once. Do not run two sweeps at the same time on one server: the memory
   pressure causes `MEMORY_LIMIT_EXCEEDED` failures that are not real.

2. Keep only the tests that report `[ OK ]`:

   ```bash
   sed -nE 's/^.*\] ([^ :]+): +\[ OK \].*/\1/p' /tmp/run.log | sort -u
   ```

3. Run the new tests again (two or more times, and with `-j` higher than CI
   uses) and remove the tests that do not pass every time.

4. Make sure that the tests also pass on a fresh server, because CI starts
   from one. For example, a test that reads `system.query_log` can depend on
   the queries of other tests.

**Rule:** add only tests that pass reliably. Before you remove a test or
decide not to add it, find out whether it fails because of a bug in
clickhouse-rs. The harness exists to find those bugs. See
[`AGENTS.md`](AGENTS.md) for the steps.

To compare with the real `clickhouse-client`, run the same tests through it:

```bash
UPSTREAM_TEST_LIST=<(echo 00007_array) tests/clickhouse-test-runner/scripts/run-with-real-client.sh
```

The script selects the tests as `run-upstream-tests.sh` does (also with
`KNOWN_FAILURES`, `SHARD_INDEX` and `SHARD_TOTAL`), and gives
`tests/clickhouse-test` the same arguments
([`scripts/selectors.sh`](scripts/selectors.sh)), so both run the same tests
in the same way. It has no `RETRY_FAILED`.
By default the script runs `clickhouse-client` in the server container
(`docker exec`; set `CLICKHOUSE_CONTAINER` to its name). With
`REAL_CLICKHOUSE_BINARY=/path/to/clickhouse` it runs that binary. A test that
passes there and fails through clickhouse-rs shows a bug in clickhouse-rs, in
this program, or a difference of the HTTP interface (see
[`AGENTS.md`](AGENTS.md#environment-causes)).

## How the program imitates clickhouse-client

The program sends nothing that `clickhouse-client` does not send, because some
tests read their own queries from `system.query_log`.

- **Statements.** The program splits the input into statements as
  `clickhouse-client` does: at a top-level `;`, with the same-line trailing
  comment kept with its statement. It sends each statement with its `;`. The
  inline data of `INSERT ... FORMAT <name>` (other than `Values`) ends at the
  first empty line (`\n\n` only, not an empty line of CRLF line endings) after
  the spaces and the one line end that follow the name, and goes byte for
  byte. The name is the next token after `FORMAT`, also after a comment or
  in quotes (`FORMAT /* c */ "CSV"`). The program reads the tokens as the
  ClickHouse lexer: `$` is a letter of a word (`a$x$` does not start a
  heredoc, and `f$format` is a name, not the keyword), but a number ends at
  `$` (`1$a$` is `1` and a heredoc). A `;` just after the format name ends
  the INSERT (no data), and an `INSERT` of a query (`SELECT`, a query in
  parentheses, a FROM-first query) takes inline data only with the table
  function `input` (also a quoted name, `` `input` ``), at the `FORMAT` that
  ends the query: after a complete
  operand, with the rules of the `FORMAT` clause of a query (see "Output
  formats"; `SELECT v AS format FORMAT CSV`). Otherwise it ends at `;`. An
  `INSERT` can start with a `WITH` clause, as in the parser (`WITH 1 AS x
  INSERT INTO t FORMAT TSV`). As
  in `clickhouse-client`, only `Values` with this case is the `Values` format
  here (`FORMAT values` ends at an empty line). After `FORMAT Values` a
  comment is data, and the data of the last `INSERT` with no `;` goes to the
  end of the text. A `;` in parentheses ends a statement that does not parse:
  as `clickhouse-client` after a parse error, the statement goes to the end of
  that line, with the test hint of the line. The `-- Tags:` header is not part
  of a statement. Every statement runs, with or without `--multiquery`. The
  input must be UTF-8: `Client::query_raw` takes the SQL as `&str`.
- **Test hints.** `-- { serverError X }`, `-- { clientError X }` and
  `-- { error X }` (codes or names) make the error the expected result. An
  error hint in a leading comment is ignored, as upstream. A hint in the
  inline data of an `INSERT` counts: `clickhouse-client` reads the hints in
  the query, its data and the trailing comment. Through
  clickhouse-rs the server finds all errors, so a server error can satisfy a
  `clientError` hint, and a syntax error can satisfy a `serverError` hint
  (`clickhouse-client` refuses that hint for a statement that it cannot
  parse; the program cannot tell such a statement from one that only the
  server refuses). An error that the program finds itself
  (`NO_DATA_TO_INSERT`) satisfies only a `clientError` or `error` hint, as in
  `clickhouse-client`. `-- { echo }` and `-- { echoOn }` (in any comment) start
  to print the statements and `-- { echoOff }` stops it; a statement with a
  syntax error is not printed (`clickhouse-client` parses before it echoes).
  `-- { retry ... }` is not supported.
- **Sessions.** `SET`, `USE` and temporary tables last for the whole
  invocation: the client has one `session_id` setting
  (`Client::with_setting("session_id", ...)`), so all requests run in one
  server session, also after an error. clickhouse-rs sends the database of the
  client with each request (`Client::with_database`), so after a `USE` the
  program changes the database of the client.
- **Statement types.** Each statement is a `Client::query_raw()` query (not
  `Client::query()`, which reads `?` as a bind placeholder). Statements that
  start with `SELECT`, `WITH` (not the `WITH` clause of an `INSERT`), `FROM`,
  `SHOW`, `DESC`, `DESCRIBE`, `EXISTS`,
  `EXPLAIN`, `CHECK`, `KILL`, `BACKUP` or `RESTORE` run with
  `Query::fetch_native()` (with `FORMAT Null`: `Query::fetch_bytes()`, see
  "Output formats"); all other statements run with `Query::execute()`. An
  `INSERT` with inline data goes as
  one statement through `execute()`: the HTTP request body has the query and
  the data. An `INSERT` with no data in its text (nothing after
  `FORMAT <name>` up to the end of the text, or nothing but a `;` after
  `VALUES`; an `INSERT` of a query, also a FROM-first query, only with
  `input`) takes its data from stdin, as in
  `clickhouse-client --query 'INSERT ... FORMAT CSV' < file`: the program
  sends the query and the data with `Client::insert_formatted_with()`. With
  no data in stdin (always when the statements come from stdin), the
  `INSERT` fails with `NO_DATA_TO_INSERT`, or does nothing when
  `throw_if_no_data_to_insert` is 0 (on the command line or in a `SET`).
  With `--query`, an `INSERT` with data in its text also looks at stdin
  (when it is not a terminal; it waits for the first bytes only), as in
  `clickhouse-client`: with data there and `async_insert` 1 (the default;
  on the command line or in a `SET`), it fails with `NOT_IMPLEMENTED`, and
  the data stays for the next `INSERT` with no data in its text. With
  `async_insert` 0, `clickhouse-client` inserts both data; the program does
  not send both, and stops with an error of its own. It also stops when the
  `INSERT` has `SETTINGS` (also in a query in parentheses) or a
  `compatibility` setting is set (on the command line or in a `SET`): these
  can change `async_insert`, and the program does not read them for it (a
  word `SETTINGS` in the data, or a column named `settings`, also counts).
  For every `INSERT`, a stdin that cannot be read (a directory) has no data,
  as in `clickhouse-client`. The
  program reads the parts of an `INSERT` in the order of the ClickHouse parser
  (table, columns, `FROM INFILE`, `SETTINGS`, then `VALUES`, `FORMAT` or a
  query; `PARTITION BY` after a table function); an `INSERT` that the parser
  refuses there (`INSERT INTO t typo VALUES`, `db.t.x`) goes to the server,
  which reports the error. The program does not check the values of
  `SETTINGS` or the expression of `PARTITION BY`: an error there gives
  `NO_DATA_TO_INSERT`, or no error with `throw_if_no_data_to_insert` 0, where
  `clickhouse-client` gives `SYNTAX_ERROR`. An `INSERT ... FROM INFILE`
  takes no data from the text or from stdin.
  After `SET dialect` to another language (KQL, PRQL, ...) or
  `SET implicit_select = 1`, more statements run with `fetch_native()`: in
  another language all statements other than `SET`, and with `implicit_select`
  all statements that do not start with a DDL or DML keyword (`INSERT`,
  `CREATE`, `SET`, ...). A statement in another language goes without its
  trailing `;` (the server takes the request body as one query). The program
  splits KQL statements by the SQL rules, which is not correct for all KQL
  (known shim gap `[shim-kql-split]`).
- **Values.** The program reads each column of each block with
  `Column::iter::<Value>()`. `Value` implements
  `clickhouse::native::decode::Decode`: the client does the column layout
  (null maps, `LowCardinality` dictionaries, array offsets, maps) and calls
  `decode` for each value. `decode` calls the client's own decoders for the
  integers, floats, `Bool`, `IPv4`, `IPv6` and `UUID` (the `uuid` feature). It
  reads the other fixed-width values (`Date`, `DateTime`, `Decimal`, `Enum`,
  `Time`, ...) with the client's integer decoders of their storage width, and
  the 256-bit values with `ValueReader::read_bytes_fixed()`. A `String` is the
  raw bytes (`ValueReader::native_bytes()`). Map entries keep the order of the
  server. A custom `Decode` type cannot decode a tuple (see
  `[native-tuple-iter-not-public]` in the allowlist), so the program reads a
  `Tuple`, `Nullable(Tuple)` or `Array(Tuple)` column with the client's own
  tuple decoder, `(Value, Value, ...)`.
- **Rendering.** The program writes the values as the server writes
  `TabSeparated`: escaped strings and `\N` at the top level, quoted strings
  and `NULL` inside `Array`, `Tuple` and `Map`; the shortest float text in the
  layout of the server (`1e21`, `1.5e-7`, `nan`, `-0`; of two shortest texts
  equally near the value, the one with the even last digit); decimals without
  trailing zeros; `DateTime64(P)` with P digits; `Time` up to `999:59:59`;
  IPv6 as `formatIPv6` writes it. A `DateTime` with a time zone in its type is
  written in that zone (with the `chrono-tz` rules); a `DateTime` without a
  time zone is written in UTC, because clickhouse-rs does not tell the time
  zone of the server or the session (the CI server runs in UTC; see
  `[session-timezone]`). The program does not follow the settings that change
  the text output of the server, such as
  `output_format_decimal_trailing_zeros` (known shim gap
  `[shim-output-setting]`).
- **Output formats.** The server sends `Native`, and the program writes the
  result itself in the `TabSeparated` family (also `TSVRaw` and
  `...WithNames[AndTypes]`) or `Null`. A statement with any other output
  format fails (known shim gap `[shim-output-format]`: the program does not
  ask the server for a text format, because then the test checks only the
  transport). The program removes the `FORMAT` clause of a query, so that the
  server uses the `Native` default format of `fetch_native()`. `FORMAT <word>`
  is the clause only at the end of a complete query and when `<word>` is a
  output format of the pinned server (also a quoted name, with the escapes of
  ClickHouse: `` FORMAT `T\x53V` ``; [`src/formats.rs`](src/formats.rs), from
  `system.formats`, generated by `scripts/gen-formats.sh`; the live test
  `format_names_match_server` checks it); otherwise `format` is a name
  (`SELECT format res`, `FROM format t`, `2 * format TSV`, `SELECT ALL format
  TSV`, `TOP 1 format TSV`, also after the `.` of a name and a space: `t.
  format TSV`), and the query goes to the server as
  it is: the server reports an unknown format (`UNKNOWN_FORMAT`, as
  `clickhouse-client`) or an input-only one
  (`FORMAT_IS_NOT_SUITABLE_FOR_OUTPUT`; `clickhouse-client` reports it only
  after the query runs, so an error of the query comes first there). A
  statement has one clause, and one more for each `EXPLAIN AST` (it keeps the
  clause of the explained statement). The program removes the last clause,
  also when an `EXPLAIN AST` has only one, which can belong to the explained
  statement (known shim gap `[shim-explain-ast-format]`). With more clauses
  (`FORMAT Native FORMAT TSV`), or with other text than a `SETTINGS` list
  after the last one, it removes none: the server reports the syntax error,
  as for `clickhouse-client`. Known differences, in forms that no test of the
  allowlist has: a first clause with a name that is not an output format
  does not count (`FORMAT xyz FORMAT TSV`: the program removes the second
  one, and the server reports `UNKNOWN_FORMAT` where `clickhouse-client`
  reports `SYNTAX_ERROR`); a pipe `|>` after the `SETTINGS` list is not seen
  as other text; in an `EXPLAIN` of an `INSERT`, the program does not count
  the clauses and removes the last one, but the server gives the first
  `FORMAT` to the `INSERT` (with `input` or with data), the next one to the
  `EXPLAIN`, and ignores the text after it. An
  expression alone (`SET implicit_select = 1`) has no `FORMAT` clause: the
  text goes to the server as it is (`SYNTAX_ERROR`, as in
  `clickhouse-client`). It keeps
  `FORMAT Null`, so that the server gets the text of the test (a test can
  read it back from `system.query_log`). The server then sends nothing, in
  the `Null` format, which `fetch_native()` refuses, so the query runs with
  `fetch_bytes("Native")`: it sends the same `default_format` as
  `fetch_native()`, which is part of the key of the query result cache. For
  `EXPLAIN`, `ignore_format_null_for_explain` (on by default) makes the
  server ignore `FORMAT Null` and send the plan in `Native`: that query runs
  with `fetch_native()`, and the program writes the plan. An `EXPLAIN` in
  parentheses is a `SELECT` for the server, which keeps the clause there.
  The program follows a `SET` of `ignore_format_null_for_explain`, as
  `clickhouse-client` does, but not the setting on the command line (it does
  not go to the server), in a `SETTINGS` clause of the `EXPLAIN`, or from a
  `compatibility` older than 26.2; no upstream test uses them for it. When
  the server sends a result where the program expects none (also for
  `EXPLAIN AST`, whose `FORMAT` belongs to the explained query), the
  statement fails with an error of the program; when the server keeps the
  clause where the program expects a plan, it fails with the `Null` format
  error of `fetch_native()`. The program also keeps the clause in
  another language than SQL. The type line of `...WithNamesAndTypes` is the
  `DataTypeNode` of the client. The `TSVRaw...` formats write top-level
  strings and `Enum` labels, and the header lines, without escapes.
- **TLS.** `--secure` fails with an error, also with `--no-secure` (as in
  `clickhouse-client`, `--secure` counts when it is given at all): the
  program is built without a TLS
  feature of clickhouse-rs, so it connects over HTTP only.
- **Settings.** Of the settings on the command line, only `log_comment`,
  `max_insert_threads`, `max_threads` and `send_logs_level` go to the server,
  with each query (`Query::with_setting`), as in `clickhouse-client`. A `SET`
  of the same setting in the test replaces the command-line value. The
  program reads `throw_if_no_data_to_insert` and `async_insert` itself, as
  `clickhouse-client` (which also sends `async_insert` to the server; the
  program does not). It reads the value of a `SET` as the parser does: a
  string without its quotes and escapes (a heredoc as it is); `DEFAULT` is
  the default of the setting (not the command-line value); a Bool is `0` or
  `1` in any number form (`00`, `0x0`), `true` or `false`, or no value (`SET
  async_insert` is true). `--param_<name>=<value>` gives a query parameter
  (`Query::with_setting("param_<name>", value)`, the raw value, as
  `clickhouse-client` sends it). A `SET param_<name> = ...` replaces it: the
  session holds the new value, so the parameter no longer goes with each
  query, and `USE {name:Identifier}` uses the new value.
- **Errors.** An unexpected error stops the program. It writes the error to
  stderr (a server error with its code and name), and the exit code is the
  error code modulo 256 (or 1). The program writes each block of a result
  when it comes, so the rows before an error in the middle of a result are in
  the output, as in `clickhouse-client`. clickhouse-rs gives a server error as the text
  of the exception (`Code: 60. DB::Exception: ...`); the program reads the
  code from it.
- **Error names.** [`src/errorcodes.rs`](src/errorcodes.rs) maps the error
  names of test hints to codes.
  [`scripts/gen-error-codes.sh`](scripts/gen-error-codes.sh), which
  `fetch-upstream.sh` runs after each checkout, generates it from
  `src/Common/ErrorCodes.cpp` of the upstream checkout (with bash, sed and
  grep; no Rust toolchain), so it always matches the tests. Commit the file
  when it changes.

## Known failures

The end of [`allowlist.txt`](allowlist.txt) lists the tests that fail
because of a bug in clickhouse-rs or a gap in this program, in groups. Each
group header describes the cause and gives a small reproduction. A test that
cannot pass for an environment cause (a cluster, ZooKeeper, server
configuration, features of `clickhouse-client` itself, the HTTP interface) is
not listed; see [`AGENTS.md`](AGENTS.md#environment-causes). The program does
not try `.sh` tests.

At the pinned version 26.10.4.207, of the 12,961 `.sql` and `.sql.j2` tests,
9,680 run and 1,154 are known failures in 26 groups: 22 client groups (854
tests) and 4 shim groups (300 tests). The other tests cannot pass for an
environment cause, are long tests (the sweep of "Grow the allowlist" gives
`--no-long`), or the runner skips them on this server (tests that need
shards or the stateful datasets). The first lines of `allowlist.txt` give the
current counts.

## CI

[`upstream-sql-tests.yml`](../../.github/workflows/upstream-sql-tests.yml)
runs the allowlist nightly, manually, on pushes to `main` and on pull
requests that change this directory or the workflow.

To run it on another pull request, for example the fix of a client bug, add
the `tests:run-core-sql` label. The workflow
[`upstream-sql-tests-label.yml`](../../.github/workflows/upstream-sql-tests-label.yml)
then tests the pull request as it is when the label is added, and removes
the label when it ends. To test a later push, add the label again. The token
of a pull request from a fork cannot remove the label, so remove it by hand
before you add it again. When you remove the label and add it again during a
run, the new run cancels the tests of the old run. Only the new run removes
the label. GitHub starts no run while the pull request has a merge conflict.
A label that you add then stays on, so remove it by hand, and add it again
after you resolve the conflict.

- The `lint` job runs `cargo fmt -- --check`, `cargo clippy --all-targets --
  -D warnings` and the unit tests of the program. The `ci.yml` workflow does
  not build this package, because it is not a member of the root workspace.
- The `upstream-sql-tests` jobs are the shards `1..N` of the allowlist
  (`SHARD_INDEX`, `SHARD_TOTAL`), at `-j 4`. There are 4 shards of about
  2,420 tests. One shard takes about 4 minutes of tests on a 4-vCPU runner,
  plus the build of the program, the upstream checkout and the server start.
  (The full list takes about 10 minutes at `-j 6` on 32 vCPUs.) The job of
  shard 1 also runs the live tests of the program.
- The server is the stock image of the pinned version with
  `CLICKHOUSE_SKIP_USER_SETUP=1`, as in step 1 of
  [Run the tests locally](#run-the-tests-locally).
- CI does not run failed tests again (`RETRY_FAILED` is not set): no known
  client bug makes random tests fail. Both scripts also turn off the runner's
  own retries (`--dont_retry_failures`).
- On a failure, the job uploads the `.stdout`, `.stderr` and `.diff` files
  of the failed tests and the log of the program as an artifact.
- The server version and the upstream tests are pinned together in
  [`clickhouse-version`](clickhouse-version). A new ClickHouse release
  changes nothing in CI, so a pull request never fails because of a release
  that it does not touch. A bump is a pull request of its own; see
  [`AGENTS.md`](AGENTS.md#bump-the-server-version).
- The `clickhouse_version` input of a manual run tries another version
  without a commit, for example before a bump. The live tests run on that
  version too: where the answer depends on the server version (the list of
  formats, the error of a query), they compare with the answer of that
  server.
- When an allowlisted test is not in the checkout (upstream renamed or
  removed it), the run shows a warning with the names.
- If a shard takes much more than a few minutes, increase the number of
  shards: change the `shard` list and `SHARD_TOTAL` together.

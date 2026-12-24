---
name: issue-classification
description: >
  The classes of an issue in this ClickHouse client repository: the impacts
  (Security, Data integrity, Stability, Performance) and the area (Connectivity,
  Data types & formats, Queries, Configuration, API & diagnostics, Environment,
  Docs & project, Other), and the native classes (format, protocol) of an issue
  that needs a change in the client's code for the Native format or the native
  TCP protocol. Use this skill when the task is to "classify an
  issue" or "give the classes of an issue", and when you triage, file, or
  prioritize an issue: the issue-priority skill uses the impacts.
---

# Issue classification

The classes name **what kind of problem an issue is about**, with the same words in every
ClickHouse client repo. They are an input to the priority, and they make issue counts
comparable across clients.

An issue has:

- **Impacts** — what goes wrong: none, one, or more of the four impact classes.
- **One area** — the part of the client whose behavior is wrong or missing.
- **Native classes** — none, one, or both of format and protocol: the issue needs a change in
  the client's code for the Native format or for the native TCP protocol.

The classes do not replace the kind of request (bug, feature, question) or the reach tier of
a repo's priority rules.

Every ClickHouse client repository has a copy of this file, so that any agent can classify an
issue in the repository. Keep the copies the same where you can, so that the classes mean the
same in every client. Put a change that applies only to this repository in the section "This
repository" at the end.

## Rules

1. Give each impact that applies, one area, and each native class that applies.
2. Use only what the issue, a reproduction, or code inspection of the current code
   **shows**. Do not give a class for an effect
   that is only possible. Classes can raise the priority, so each class needs evidence.
3. Classify by the **observed effect**, not by the location of the code. Example: a
   connection-string defect that makes the client drop rows with no error has the impact
   Data integrity. The native classes are the exception: they follow the code (section
   "Native classes").
4. Data integrity and Stability are for defects only. Security and Performance are also for
   feature requests: a new authentication method, a request to make an operation faster.
   The priority rules rate such requests as feature requests.
5. An issue with no harm has no impact. This is the normal case.

## Impact classes

| Impact | Use when |
|---|---|
| **Security** | Two parts. A **vulnerability**: a defect makes the protection weaker: it exposes credentials or data (also a secret that leaks to a log, an error message, a URL, or another host), lets a value change the meaning of a query (injection), skips or weakens a TLS or identity check, corrupts memory (an out-of-bounds write, a use after free), or lets input that the application takes from its users stop the client; also a vulnerability in a dependency. The boundaries "Hostile server or network" and "Dependencies" below say when these count. **Authentication**: an authentication method that does not work or is missing, or how the client takes credentials (for example a token provider or a credentials file); a secret that leaks is a vulnerability, not authentication. Say which part applies: the priority rules of a repo rate the two parts differently. |
| **Data integrity** | Data that the caller wrote, or a result that the caller reads, is missing, incomplete, or different from the value given or stored, and the client reports no error. A write that stays although the client reports an error counts too (see the boundaries). This includes a failed operation that the client reports as a success, a server error that the client ignores, overflow, lost precision, a time zone shift, a wrong decode, a stream that loses synchronization, a duplicate write, and a write to the wrong table. |
| **Stability** | The process stops in a way that the caller cannot handle as a normal error (abort, segmentation fault, unrecovered panic, stack overflow), a call does not return (deadlock, hang), or a resource leaks until none is left (connections, sockets, memory). Also a thread-safety defect. |
| **Performance** | The result is correct, but the operation is too slow, or uses too much memory or CPU. Also a request to make an operation faster. |

Boundaries:

- **Data integrity needs "no error".** When the client rejects a value with an error and
  stores nothing, the issue has no Data integrity impact. When the caller gets an error, but
  the error is wrong or not clear, the issue has no Data integrity impact either: it has the
  area API & diagnostics. One exception: a write that stays in the table although the call
  reported an error is Data integrity, because the caller cannot know that the data is there
  (for example, a retry after an error writes the rows a second time). So for a write, check
  the stored rows, also after an error.
- **Bytes on the wire.** Other bytes on the wire are not wrong data when the stored and the
  returned values are correct.
- **Security and values that are not quoted.** A value or an identifier that the client
  does not quote or escape gets Security only when the issue shows a path from untrusted
  input. A string value that leaves its literal because the client does not escape it is
  such a path. An identifier that the client does not quote, with no such path, is the area
  Queries with no impact.
- **TLS.** A TLS check that the client skips or weakens is Security. A connection with TLS
  that fails has no impact; its area is Connectivity.
- **Memory.** High memory use without a failure is Performance, not Stability.
- **Hostile server or network.** A hang, or a crash with no memory corruption, that only a
  hostile server or network causes is Stability, not Security. Memory corruption is a
  vulnerability also when only a hostile server or network causes it. A crash while the
  client reads data from the server (for example an access violation or `SIGSEGV`) can be
  memory corruption: rule that out by code inspection before you classify it as Stability.
- **Dependencies.** A vulnerability in a dependency is Security (vulnerability) when the
  client calls the vulnerable code, and also when it is not published yet. A published one
  (CVE or GHSA) in code that the client does not call has no impact: the issue asks for a
  dependency update (area Environment). Report one that is not published yet also to the
  maintainers of that dependency, in private, through their security policy, never in a
  public issue.
- **An error is not Stability.** A normal exception or error value is not a crash. In Go
  and Rust, a panic that the library does not recover is Stability. In Java, a
  `StackOverflowError`, `OutOfMemoryError`, or `VerifyError` is Stability.

## A vulnerability that is not public yet

A security issue must not stay public with a description of how to reproduce it. An issue
is a **confirmed vulnerability** when a run or code inspection shows one of these:

- credentials or data are exposed to a party that must not get them (also a secret that leaks);
- a value changes the meaning of a query (injection);
- a TLS or identity check is skipped or weakened;
- memory corruption (see "Hostile server or network" in the boundaries above);
- a vulnerability in a dependency that is not published yet (see "Dependencies" above);
- input that the application takes from its users stops the client.

Never put a confirmed vulnerability into a public comment, issue, pull request, or
Classification line. Report it in a private GitHub vulnerability report for this repository
(**Security** → **Report a vulnerability**). The issue-priority skill of this repository says
how to handle the public issue and how to rate the vulnerability. When you can neither confirm
nor rule out a vulnerability, do not discuss it in public either: ask a maintainer in private,
or send a private report that says what is not confirmed.

These are not affected: a vulnerability that is already public (a published CVE or GHSA, for
example in a dependency), and the part authentication (a method that does not work or is
missing). Classify them as usual.

## Area classes

| Area | Scope |
|---|---|
| **Connectivity** | Connect and handshake, a connection with TLS, proxies and redirects, the connection pool, keep-alive, reconnect and failover, retries, timeouts, cancellation, the transport (HTTP, native TCP), compression on the wire. |
| **Data types & formats** | Parsing of type names, encoding and decoding of values, the mapping to language types and to rows or objects (POJO, serde, struct), data formats (Native, RowBinary, JSON, Parquet, Arrow), support for a new type or format. |
| **Queries** | How the client builds a statement: parameters and placeholders, quoting and escaping, SQL parsing in the client, size limits of the statement and its parameters. How the client runs a statement: batches and streaming inserts, sessions and roles, external data, totals, asynchronous inserts, the queries that the client sends on its own (`DESCRIBE`, server information), caches of table structure. |
| **Configuration** | Reading and passing options: connection strings, DSNs, URLs, and option objects (parsing, validation, defaults); ClickHouse settings for a connection or a query; settings that the client sends on its own. |
| **API & diagnostics** | The shape of the public API (a missing method or overload, a wrong type signature), and conformance to a standard interface that the client implements (JDBC, ODBC, ADO.NET, `database/sql`, DB-API, SQLAlchemy, R2DBC), including metadata and catalog functions. Errors that are wrong, incomplete, or not clear. Logging, metrics, tracing, progress, the query ID. |
| **Environment** | A build from sources, support for a compiler, runtime, operating system, or architecture, package managers, released artifacts, installers, dependencies. Also a failure with one ClickHouse server version only, or with one third-party tool only (Power BI, Tableau, Spark, DBeaver). |
| **Docs & project** | Documentation, examples, or the changelog are wrong or missing. Tests, CI, the release process, refactoring. |
| **Other** | No area fits. |

Boundaries:

- **Configuration or the area that an option controls.** If the client reads an option
  correctly but the behavior that the option controls is wrong, use the area of that
  behavior. Example: a keep-alive option that has no effect is Connectivity.
- **Authentication.** An authentication issue has the impact Security and the area
  Connectivity.
- **Environment or the area of the failure.** Use Environment when the same call works in
  general, and fails only with one server version, one platform, or one third-party tool.
  A failure with all server versions and without the tool has the area of the failure.
- **API & diagnostics or the area of the failure.** When the problem is the quality of an
  error, use API & diagnostics. When the problem is that the operation fails at all, use
  the area of the operation.

Rules for **Other**:

- Other is the last choice. Say why no area fits.
- Other does not raise the priority.
- A subject that repeats in Other is a sign that a class is missing: report it.

## Native classes

The native classes mark an issue that needs a change in the client's **native code**: its
codec for the ClickHouse `Native` format, or its implementation of the native TCP protocol. A
shared core for this code is planned (`ClickHouse/ch-core-rs`). The native classes count how
much maintenance this code needs in each client.

| Native class | Code |
|---|---|
| **format** | Reading and writing data in the `Native` format, over HTTP (`FORMAT Native`) and in the Data packets of the native protocol: the block structure (column and row counts, column names, type names), the parsing of the type names of a block, and the bytes of each column type: fixed widths, null maps, offsets, LowCardinality dictionaries and keys, serialization versions and kinds (also sparse columns), Variant and Dynamic discriminators, JSON paths. |
| **protocol** | The native TCP protocol: the packets and their fields (Hello and its addendum, Query with the client information, the settings, and the parameters, Data, Exception, Progress, ProfileInfo, ProfileEvents, Totals, Extremes, Log, TableColumns, Ping, Cancel, EndOfStream), the negotiation of the protocol revision and the features that the revision controls, the order of the packets, the framing of compressed blocks (checksum, method, sizes), and external tables in the protocol. |

Rules:

1. Classify by the **code**, not by the observed effect (an exception to rule 3 of "Rules").
   Give a native class when a run, code inspection, or the fix shows that the cause is in that
   code. A feature request gets a native class when the feature changes that code, for
   example support for the native protocol, for a new type in the Native format, or for a new
   packet.
2. The code around the native code gets no native class: the conversion between a decoded
   value and a language type (a scan into a struct or an object, a time type of the
   language), the connection pool, TLS, the socket, timeouts and retries, the public API, and
   the other formats (RowBinary, JSON, Arrow, Parquet, ODBCDriver2). A failure that occurs
   only with the native protocol, but that has its cause in this code, gets no native class.
3. Code that the client uses for the Native format and for another format (for example one
   parser of type names) gets the class format when the defect also occurs on the Native
   path.
4. When the evidence does not show where the cause is, give no native class.
5. The native classes do not change the impacts, the area, or the priority. A format issue
   usually has the area Data types & formats. A protocol issue usually has the area
   Connectivity, Queries, or API & diagnostics. A failure with one server version only has
   the area Environment.
6. A client that has no native code gets a native class only for a request to add it.

On GitHub, the label `native-format` shows the class format, and the label `native-protocol`
shows the class protocol.

| Issue | Classification |
|---|---|
| A `LowCardinality(String)` column is written with wrong dictionary keys | `impact: Data integrity · area: Data types & formats (LowCardinality(String)) · native: format` |
| The client cannot read a new serialization version of `JSON` that one new server version sends | `impact: none · area: Environment (JSON, ClickHouse 26.x) · native: format` |
| The client sends the client version 0.0.0 in the Hello packet, and one server version rejects it | `impact: none · area: Environment (client version, ClickHouse 26.10) · native: protocol` |
| The client allocates a new buffer for each compressed block | `impact: Performance · area: Connectivity (compression) · native: protocol` |
| A request to support the native TCP protocol | `impact: none · area: Connectivity (native protocol) · native: protocol` |
| A scan of a `DateTime64` column into a time type of the language loses the time zone | `impact: Data integrity · area: Data types & formats (DateTime64)`: the conversion to a language type is not native code |
| The connection pool leaks connections that use the native protocol | `impact: Stability · area: Connectivity (connection pool)` |

## Examples

| Issue | Impacts | Area |
|---|---|---|
| A bare `Enum(...)` type hint is written as `Enum8`, which corrupts the data | Data integrity | Data types & formats |
| A flush returns no error when the server rejects the INSERT | Data integrity | Queries |
| The connection pool leaks connections until none is left | Stability | Connectivity |
| String parameters are not escaped | Security (vulnerability) | Queries |
| `LowCardinality(Nullable(String))` cannot be read: the client returns an error | none | Data types & formats |
| A server error loses its code when the response arrives in two chunks | none | API & diagnostics |
| A request for Kerberos authentication | Security (authentication) | Connectivity |
| Each compressed read fails on one new server version | none | Environment |
| Parameter binding takes quadratic time | Performance | Queries |

## How to write the classification

One line, in this form. In a triage comment, the line has the name **Classification**:

`impact: <impacts, separated by a comma, or "none"> · area: <area> (<subject>)`

When a native class applies, add it at the end of the line: ` · native: format`,
` · native: protocol`, or ` · native: format, protocol`. When none applies, add nothing.

For Security, add the part in parentheses: `Security (vulnerability)` or
`Security (authentication)`.

The **subject** names what the issue is about inside the area, in one to four words. Use the
names that ClickHouse or the client API uses:

- **Data types & formats:** always the ClickHouse types or the data format, for example
  `(Enum8, Enum16)`, `(Map)`, `(DateTime64)`, `(RowBinary)`, `(Parquet)`. "Data types &
  formats" alone does not say which type.
- **Other areas:** the feature, for example `(cancellation)`, `(TLS)`, `(connection pool)`,
  `(query parameters)`, `(sessions)`, `(mid-stream errors)`, `(logging)`, `(release process)`.
- With two areas, give a subject after each one.

Examples: `impact: Data integrity · area: Data types & formats (Map)`,
`impact: none · area: Configuration (URL parameters)`,
`impact: Security (vulnerability), Stability · area: Connectivity (TLS)`,
`impact: none · area: Connectivity (ZSTD compression) · native: protocol`.

## This repository

In this repository, "the client" is any of the crates of the workspace: `clickhouse` (the
client), `clickhouse-macros` (`macros/`, the `#[derive(Row)]` macro), `clickhouse-types`
(`types/`, the parser of the type names in the `RowBinaryWithNamesAndTypes` header and in
Native blocks), and `clickhouse-ext-arrow` (`ext-arrow/`, `fetch_arrow()` and `insert_arrow()`
with `FORMAT ArrowStream`). The client implements no standard interface: the area API &
diagnostics is about the Rust API of these crates. Use the module to find the code, not the
area: the area comes from the observed effect (rule 3 of "Rules"). The areas cover these parts
of the client:

| Area | Parts of this client |
|---|---|
| **Connectivity** | The HTTP transport (`hyper`, `Client::with_http_client()`), TLS and the TLS features (`native-tls`, `rustls-tls*`), compression on the wire (`Compression`, the features `lz4` and `zstd`: `Accept-Encoding` for queries, `decompress=1` for inserts), the timeouts (`with_timeouts()` of `Insert`, `InsertFormatted`, `InsertNative`, and `Inserter`), a cursor or a future that the caller drops, and authentication (`with_user()`, `with_password()`, `with_access_token()`). |
| **Data types & formats** | The mapping between ClickHouse types and Rust types through `serde` (`src/rowbinary/`: `RowBinary` and `RowBinaryWithNamesAndTypes`); the `serde` helpers (`clickhouse::serde`: `ipv4`, `uuid`, `uuid_vec`, `time`, `chrono`, and their `option` and `vec` modules); `clickhouse::types` (`Int256`, `UInt256`, `BFloat16`); the validation of a `Row` against the schema (`src/rowbinary/validation.rs`, `clickhouse-types`); the Native format (`src/native/`); the Arrow data of `clickhouse-ext-arrow`. |
| **Queries** | `Client::query()` and `query_raw()`; the client-side binding of `Query::bind()` (`?`, `??`, `?fields`, `sql::Identifier`, `src/sql/`); the server-side parameters of `Query::param()` (`{name:Type}`); `execute()` and the `fetch*()` methods; the inserts (`Client::insert()` with `Insert`, `Client::inserter()` with `Inserter`, `insert_formatted_with()`, `insert_native()`, `insert_arrow()`) and the escaping of their table names; the `DESCRIBE TABLE` query of `Client::insert()` and its metadata cache (`Client::clear_cached_metadata()`); sessions (the `session_id` setting) and roles (`with_roles()`, `with_default_roles()`). |
| **Configuration** | The builder options of `Client` (`with_url()` and the query parameters of the URL, `with_database()`, `with_setting()`, `with_header()`, `with_compression()`, `with_validation()`, `with_product_info()`), the settings of a query or an insert (`with_setting()`), and the settings that the client sends on its own (for example `database`, `decompress`, `role`, and `default_format`). |
| **API & diagnostics** | The Rust API (a missing method, a wrong signature or trait bound, `Send` and `Sync`, lifetimes); the `#[derive(Row)]` macro and its compile errors; `clickhouse::error::Error` (its variants and messages, also `SchemaMismatch` and `NotEnoughData`, and the server exceptions in a response); the `tracing` spans and the feature `opentelemetry`; the query summary and the statistics of a cursor (`summary()`, `received_bytes()`, `decoded_bytes()`); the mocks of the feature `test-util` (`clickhouse::test`). |
| **Environment** | The MSRV (`rust-version` in `Cargo.toml`, `rust-toolchain.toml`), the build with each Cargo feature and with combinations of them, the versions of the dependencies (for example `hyper`, `rustls`, and the `arrow-*` crates), the releases on crates.io, a platform. Also a failure with one ClickHouse server version only. |
| **Docs & project** | `README.md`, the crate docs on docs.rs, `docs/`, `examples/`, `CHANGELOG.md` and `ext-arrow/CHANGELOG.md`, `benches/`, `tests/`, CI (`.github/`), the release process (`release.toml`). |

Boundaries for this repository:

- **Validation.** Validation is on by default (`Client::with_validation()`). A `Row` that
  matches the schema, but that validation rejects, has the area Data types & formats. A
  validation error with a wrong or unclear message has the area API & diagnostics. Without
  validation, the client uses `RowBinary`: a `Row` that does not match the schema then gives
  `NotEnoughData` or wrong values, as the docs of `with_validation()` say. Check the contract
  before you classify such an issue.
- **`serde` and `#[derive(Row)]`.** A value that the client reads or writes wrong has the area
  Data types & formats, also when the cause is in `clickhouse-macros`. A derive that does not
  compile for a valid struct, or a compile error that is not clear, has the area API &
  diagnostics.
- **Inserts.** Values that arrive wrong in the table have the area Data types & formats. Rows
  that are lost or written twice, a server error that `end()` or `Inserter::commit()` does not
  report, a wrong table or column list, and the moments when `Inserter` commits
  (`with_max_rows()`, `with_max_bytes()`, `with_period()`) have the area Queries.
- **Query parameters.** A value that `bind()` or `param()` converts wrongly (its type,
  precision, or time zone) has the area Data types & formats. Quoting, escaping, and the
  placeholders (`?`, `??`, `?fields`) have the area Queries.
- **Cargo features.** A feature that does not build, alone or with other features, has the
  area Environment. A feature that builds, but whose behavior is wrong, has the area of that
  behavior. Example: a TLS backend that rejects a valid certificate has the area
  Connectivity.

**Native code.** The client has no native TCP protocol: all crates use HTTP, so the class
protocol is only for a request to add the native protocol. Format: the reader and the writer
of `FORMAT Native` in the crate `clickhouse`: `src/native/` (`Block`, `Column`,
`BlockBuilder`, the `Decode` and `Encode` traits), `Query::fetch_native()` with `NativeCursor`
(`src/cursors/native.rs`), and `Client::insert_native()` (`src/insert_native.rs`). The Native
code uses the type-name parser of `clickhouse-types` (`DataTypeNode`), which the validation of
`RowBinaryWithNamesAndTypes` also uses: a defect there gets the class format only when it also
occurs on the Native path (rule 3 of "Native classes").

Not native code: the compressed blocks that inserts send with `decompress=1` (`native_framing`
in `src/compression/mod.rs`, the `compress()` functions of `src/compression/lz4/` and
`src/compression/zstd.rs`, and `CompressedData` with `send_compressed()` in
`src/insert_formatted.rs`; inserts send such blocks by default, because `lz4` is a default
feature). They use the framing of the native protocol, but over HTTP they wrap the body of
every format. A defect in this code gets no native class. The compression examples with
`native: protocol` above are about the native protocol: they do not apply to this repository.
Also not native code: `RowBinary` and `RowBinaryWithNamesAndTypes` (`src/rowbinary/`), the
conversion to Rust types (`serde`, `#[derive(Row)]`), `clickhouse-ext-arrow` (`ArrowStream`),
the decoders of compressed responses (`Accept-Encoding: lz4` or `zstd`; the LZ4 frame format of
`Lz4HttpDecoder`), the parameter values as text, the connection pool, and TLS.

**The label `native-protocol`.** In this repository, the label has an older meaning that the
maintainers keep (for example on #74). Automated triage does not add or remove it: the class
protocol shows only in the Classification line. The label `native-format` shows the class
format, as in the other repositories.

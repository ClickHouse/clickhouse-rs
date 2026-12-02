---
name: issue-priority
description: >
  Decide the priority of a `ClickHouse/clickhouse-rs` issue: `Urgent`, `High`,
  `Medium`, or `Low`, for the org issue field **Priority**. Use this skill
  when the task is to "prioritize", "set the priority of", "rate", or "triage"
  an issue, or to explain why an issue has a given priority. It defines the
  reach tiers of the public API, the severity rows, the base-level matrix, the
  modifiers, and the confidence.
---

# Issue priority

This skill is the single source of truth for the **Priority** of
`ClickHouse/clickhouse-rs` issues. People and automated triage use the same
rules. Apply them in the same way to every reporter: a report of a workload, a
trace, or a reproduction with the public API is evidence, whoever sends it.

The value goes into the org issue field **Priority** (`Urgent`, `High`,
`Medium`, `Low`). The field is visible to org members only. An automated tool
sets the value once, never changes a value that is already set, and keeps the
level and its reason out of public comments.

## When to set no priority

Set no priority when one of these is true:

- A maintainer can close the issue with no further action: it is already fixed
  on `main`, a duplicate, works as intended, already supported, answered, or
  obsolete.
- Only a deprecated public API reaches the defect (a `#[deprecated]`
  attribute, or docs that call the API deprecated; for example the
  `with_option()`, `set_option()`, and `get_option()` methods,
  `Compression::Lz4Hc`, and `CompressedData::from_slice()`). Fixes to
  deprecated code are not released.
- The issue is a question, or it is about CI, the release process, or a
  discussion.

## Vulnerabilities that are not public yet

A security issue must not stay public with a description of how to reproduce
it. This section applies when a reproduction or code inspection confirms a
vulnerability that is not public yet, as the classification skill of this
repository defines it
([`../issue-classification/SKILL.md`](../issue-classification/SKILL.md), "A
vulnerability that is not public yet").

- Report it in a private GitHub vulnerability report for this repository
  (**Security** → **Report a vulnerability**), never in a public issue,
  comment, or pull request. If a public issue reports it, copy the title, the
  text, and the comments of the issue into the report first.
- Set no Priority on the public issue, and do not comment on it, close it, or
  lock it. A maintainer decides whether to close or lock it, or to ask a
  repository administrator to delete it: closing does not hide the text of the
  issue.
- Rate the vulnerability with the rules below, and put the level and its reason
  into the private report as the proposed severity.

A vulnerability that is already public (a published CVE or GHSA, for example in
a dependency), and an authentication method that does not work or is missing,
get a Priority on the issue as usual.

## 1. Reach

**Reach** tells how many applications can hit the defect. It comes from the
public API that leads to the code with the defect: an API that almost every
application calls has a high reach, an API that few applications use has a low
reach. There are four tiers, highest first:

- **Core:** almost every application calls this API.
- **Common:** many applications use it, but not all.
- **Narrow:** few applications use it (rare types, experimental APIs, special
  setups).
- **Satellite:** applications do not import it (examples, tests, docs, tools).

To find the tier, find the most-used public API that reaches the defect, and
look it up in the table below. Use the API, not the file that contains the
defect: `Insert` sends its data through `InsertFormatted`, and `Inserter`
through `Insert`, so a defect in `src/insert_formatted.rs` that
`Insert::write()` reaches is Core, also when the issue shows it with
`insert_formatted_with()`.

**Then look at the trigger**: the input, the type, the option, or the setup
that the defect needs. A common method or type alone says little. Rate the
trigger of the defect, not the trigger of the reproduction in the issue: a
short reproduction often uses a rare value for a defect that common values also
show.

- When the defect needs a trigger that few applications have, use **Narrow**,
  also when the API is Core or Common. Examples: an input that few applications
  send (control characters in an `Enum` name), an option that is not the
  default and that no common setup sets, a rare server setting.
- A trigger that is not the default can still be common, for example a setting
  that a proxy, a common tool, or a framework sets, or SQL that a common tool
  generates. Then keep the tier of the API.
- Count a trigger once: when the tier table already gives a tier to the option
  (for example `Client::with_validation(false)`, which is Common), the option
  does not lower the tier again.
- When you cannot tell how common the trigger is, keep the tier of the API.
- The trigger never gives Satellite, and never raises the tier.

The defaults decide part of the table. The only default Cargo feature is
`lz4`, so queries ask for LZ4-compressed responses (`Accept-Encoding: lz4`),
and inserts send compressed blocks (`decompress=1`); `fetch_native()` and
`insert_native()` do not use compression. Validation is on by default, so `fetch*()` and `insert()`
use `RowBinaryWithNamesAndTypes`, the header parser of `clickhouse-types`, and
the `DESCRIBE TABLE` query of `insert()`. TLS needs a feature that is not a
default, but an `https://` URL, also ClickHouse Cloud, needs it.

The ADBC driver `ClickHouse/adbc_clickhouse` uses the crates `clickhouse`,
`clickhouse-types`, and `clickhouse-ext-arrow`: each `Statement::execute()` of
the driver reads through `fetch_arrow()`. Rate a defect that the driver shows
by the path in this repository.

| Tier      | Public paths |
| --------- | ------------ |
| Core      | `Client::default()` and the builder options `with_url()` (also the `database` query parameter), `with_user()`, `with_password()`, `with_database()`, `with_setting()`, `with_compression()`, `with_validation()`; the HTTP transport and its connection pool; `Client::query()` with `Query::bind()` (`?`, `??`, `?fields`, `sql::Identifier`), `execute()`, `fetch()` with `RowCursor::next()`, `fetch_one()`, `fetch_optional()`, `fetch_all()`; `Client::insert()` with `Insert::write()` and `end()`, the escaping of its table name, its `DESCRIBE TABLE` query and the metadata cache; `#[derive(Row)]` (`clickhouse-macros`) and the `serde` mapping; `RowBinaryWithNamesAndTypes`, validation, and the type-name parser of `clickhouse-types`; LZ4 compression (`Compression::Lz4`, the response decoder and the compressed blocks of inserts); error handling (`clickhouse::error::Error`, also server exceptions in the middle of a response); these types: integers up to 64 bits, `Float32`, `Float64`, `Bool`, `String`, `FixedString`, `Date`, `Date32`, `DateTime`, `DateTime64`, `Decimal32`, `Decimal64`, `Decimal128`, `UUID`, `Enum8`, `Enum16`, `Nullable`, `LowCardinality`, `Array`, `Map`, `Tuple`, and their `serde` helpers (`clickhouse::serde::uuid`, `uuid_vec`, `time`, `chrono`, and their `option` and `vec` modules); the build with the default features and the MSRV on Linux |
| Common    | TLS (`native-tls`, `rustls-tls*`); ZSTD compression (feature `zstd`) and `Compression::None`; `Client::inserter()` with `Inserter` (feature `inserter`: `write()`, `commit()`, `force_commit()`, `end()`, `with_max_rows()`, `with_max_bytes()`, `with_period()`); `with_timeouts()`; `Client::with_validation(false)` (plain `RowBinary`); `Query::param()` (server-side parameters); `query_raw()`; `fetch_bytes()` and `insert_formatted_with()` with `InsertFormatted`, `BufInsertFormatted`, `CompressedData`, and `send_compressed()`; `clickhouse-ext-arrow` (`fetch_arrow()`, `insert_arrow()`, `insert_arrow_with()`); `with_header()`; sessions (the `session_id` setting), the `query_id` setting, roles (`with_roles()`, `with_default_roles()`); the query summary and the cursor statistics (`summary()`, `received_bytes()`, `decoded_bytes()`); the `Stream` implementations of the feature `futures03`; the `tracing` spans; these types: `JSON` (as a string), `IPv4`, `IPv6`, `Int128`, `UInt128`, `Int256`, `UInt256` (`clickhouse::types`), `Nested`, `SimpleAggregateFunction`; the builds with other features and on macOS and Windows, which CI does not test |
| Narrow    | the Native format (`Query::fetch_native()` with `NativeCursor`, `Client::insert_native()`, `clickhouse::native`: `Block`, `Column`, `builder::BlockBuilder`, the `decode::Decode` and `encode::Encode` traits); these types: `Variant`, `Dynamic`, `Time`, `Time64`, `BFloat16`, `Decimal256`, `Interval`, `Nothing`, `AggregateFunction`, the Geo types (`Point`, `Ring`, `LineString`, `MultiLineString`, `Polygon`, `MultiPolygon`); unusual type names (escaped `Enum` labels, deep nesting); JWT authentication (`with_access_token()`); the feature `opentelemetry`; the mocks of the feature `test-util` (`clickhouse::test`, `Client::with_mock()`); a custom HTTP client (`Client::with_http_client()`); `with_product_info()` and `with_stack_product_info()`; `insert_unescaped()` and `insert_native_unescaped()`; `Client::clear_cached_metadata()`, `Inserter::with_period_bias()` and `with_commit_callback()`; the `client_protocol_version` setting; input that a correct server does not send; another compiler or dependency version that CI does not test |
| Satellite | `examples/`, `benches/`, `tests/`, `docs/`, `README.md`, `CHANGELOG.md`, `ext-arrow/CHANGELOG.md`, `AGENTS.md`, the agent skills and agents in `.claude/` |

## 2. Severity

**Check the contract first.** Compare the reported behavior with the docs, the
tests, and the earlier decisions of the maintainers. A request to change a
behavior that the docs or the tests define is a proposal: rate it as a feature
request (last row), not as a defect.

Then name the **impacts** of the issue with the classification skill of this
repository
([`../issue-classification/SKILL.md`](../issue-classification/SKILL.md)): none,
one, or more of Security (part vulnerability or part authentication), Data
integrity, Stability, and Performance. Most issues have none.

Then use the first severity row that fits. With more than one impact, the
highest row applies:

| Severity                | Use when |
| ----------------------- | -------- |
| Wrong data or security  | impact **Data integrity**: the client returns or stores wrong or incomplete data with no error, or reports success for a query that failed, or keeps a write although it reported an error; or impact **Security** with a vulnerability (for a vulnerability in a dependency: only when the client calls the vulnerable code) |
| Broken, no workaround   | the feature fails (an error, a hang, a panic, a leak that ends in a crash or in exhausted connections), and the caller has no reasonable workaround; also a build that fails on a supported toolchain; also an error of the wrong variant or code, when the error handler that the docs describe does not catch it (an error message that is only wrong or not clear is in the last row). The impact **Stability** (a hang, a panic, such a leak) uses this row when the caller has no reasonable workaround; also impact **Performance** when a supported workload can no longer finish within its time or memory budget |
| Workaround exists       | the feature fails, but the caller can avoid the failure with a small change in their own code (name the workaround in the reason); also impact **Performance** of a defect: a correct result with a measured slowdown or memory use that materially delays a workload, and a Performance defect with no measurement yet (a request to make an operation faster is a feature request: last row) |
| Cosmetic, docs, feature | wrong log or message text (also an error message that is wrong, not clear, or incomplete when the variant and the code of the error are correct, for example for an input that is not valid and that the client rejects with an awkward message), documentation, a feature request (also support for a new type, for example `Dynamic`); also a request to make an operation faster, and a dependency update (also one for a vulnerability in a dependency, in code that the client does not call); also impact **Performance** of a defect with a small measured effect on the workload (for example 5% slower) |

**A reasonable workaround** keeps the result that the caller asked for, in the
caller's setup, with a small and safe change (name it in the reason). These are
not reasonable workarounds: a change to another protocol or transport, skipping
a required authentication or TLS check, and a check of every returned row or
value. When the only workaround for a failure is one of these, use the row
"Broken, no workaround" in place of "Workaround exists". An issue that the row
"Wrong data or security" fits stays in that row, also when its only workaround
is one of these. Rate the impact Performance by its effect (the Performance
parts of the rows above), not by its workaround.

An issue that has the impact Security with no vulnerability (an authentication
method that does not work or is missing) does not use the first row. Rate an
authentication method that does not work by its failure ("Broken, no
workaround" or "Workaround exists"), and a request for a missing method as a
feature request.

## 3. Base level

| Severity ↓ / Reach →    | Core   | Common | Narrow | Satellite |
| ----------------------- | ------ | ------ | ------ | --------- |
| Wrong data or security  | Urgent | Urgent | High   | Medium    |
| Broken, no workaround   | High   | High   | Medium | Low       |
| Workaround exists       | Medium | Medium | Low    | Low       |
| Cosmetic, docs, feature | Low    | Low    | Low    | Low       |

## 4. Modifiers

Apply them in this order:

1. **Security with a shown path from untrusted input.** The issue or a
   reproduction shows how a value that an application takes from its users
   reaches the defect: `Urgent` at any reach. Skip the other modifiers. A
   defect that puts a caller-supplied value into SQL without quoting or
   escaping (the client-side binding of `Query::bind()` in `src/sql/`, the
   escaping of table names in `insert()` and `insert_native()`, or the
   server-side parameters of `Query::param()`) is a candidate: look for such a
   path. `query_raw()`, `insert_unescaped()`, and `insert_native_unescaped()`
   send their SQL or table name as the caller gives it: that is their
   contract. If no path is shown, rate the defect by the failure that it shows.
   A vulnerability that is not public yet goes to a private vulnerability
   report, not to a public issue (see "Vulnerabilities that are not public
   yet").
2. **Panic.** The library panics at run time: a Rust `panic` in the code of the
   crates `clickhouse`, `clickhouse-types`, or `clickhouse-ext-arrow`, for
   input that the docs allow or for data from the server. The level is at least
   `High`, at any reach. A panic unwinds the thread or the Tokio task of the
   caller, and with `panic = "abort"` it stops the whole process. These are not
   this modifier: a panic
   in the caller's code (for example in its own `Serialize` or `Deserialize`
   implementation), in `examples/`, `benches/`, or the tests; a panic that a
   `# Panics` section of the docs describes for the call (check the contract
   first); and a panic of `#[derive(Row)]` at compile time, which is a compile
   error.
3. **Ingestion.** The defect is on the insert path (`Client::insert()` with
   `Insert::write()`, `Inserter`, `insert_formatted_with()`,
   `insert_native()`, `insert_arrow()`), and the client stores data that is
   lost, corrupted, or different from the given value, with no error. This
   includes a missing field, and a column that gets a default value in place
   of the given value, or does not get its `DEFAULT` when the value is not
   given: up one level. This can give `Urgent`. Wrong data in a table stays
   wrong after the fix; a defect on the read path does not change the stored
   data.
4. **Regression in the latest published release:** up one level. This can give
   `Urgent`. It is a regression only when the latest release of the crate that
   has the defect shows the problem and the release before it does not. The
   tags are `vX.Y.Z` for the crate `clickhouse` (for example `v0.15.3` and
   `v0.15.2`), `clickhouse-types/vX.Y.Z`, and `clickhouse-ext-arrow/vX.Y.Z`. A
   defect that only `main` has (after the latest tag) is not a release
   regression: no modifier, but write "unreleased regression" in the reason, so
   that it is fixed before the next release.

A defect on the query path (`fetch*()`, `RowCursor::next()`, `fetch_bytes()`,
`fetch_native()`, `fetch_arrow()`) that does not panic gets neither of rules 2
and 3. So at the same reach and severity, a query defect ranks below a panic
and below an ingestion defect.

## 5. Confidence

A missing reproduction lowers the confidence, not the level. Record the
confidence with the value when the tool that sets it supports it:

| Confidence | Use when |
| ---------- | -------- |
| `HIGH`     | a run shows the problem (or, for a feature, code inspection confirms its absence on `main`) |
| `MEDIUM`   | code inspection shows a defect, but no reproduction was run (for example, it needs ClickHouse Cloud) |
| `LOW`      | the report lacks what a reproduction needs, or a run did not show the problem |

## 6. Reason

Write one line with the value:

`<tier> (<path>) · <impacts, or "no impact"> · <severity> · <modifiers, or "no modifier"> → <level>.`

Name the workaround when the severity is "Workaround exists". When the trigger
sets the tier, name it after the path, for example
`Narrow (fetch() of Enum8; trigger: control characters in an Enum name)`.
For the impact Performance, give the measurements before and after, and the
limit that the workload hits. When the confidence is `LOW`, say what is
missing. When the defect is in a crate other than `clickhouse`, name the crate
and the path (for example
`Core (clickhouse-types header parser, fetch() with validation)`).

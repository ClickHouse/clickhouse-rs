//! Tests that need a ClickHouse server on `localhost:8123`, such as the
//! server of "Run the tests locally" in README.md. Set
//! `CLICKHOUSE_TEST_RUNNER_LIVE=1` to run them; without it they pass without
//! doing anything.

use crate::{run, run_with_log};

const LIVE_ENV: &str = "CLICKHOUSE_TEST_RUNNER_LIVE";
const URL: &str = "http://localhost:8123";

fn live() -> bool {
    if std::env::var(LIVE_ENV).as_deref() == Ok("1") {
        return true;
    }
    eprintln!(
        "skipped: set {LIVE_ENV}=1 to run the tests against a ClickHouse server on localhost"
    );
    false
}

/// The server's own TabSeparated text for a query.
fn server_tsv(query: &str) -> Vec<u8> {
    server_output(query, "TabSeparated")
}

/// The server's own text for a query without a FORMAT clause, in `format`.
fn server_output(query: &str, format: &str) -> Vec<u8> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let bytes = clickhouse::Client::default()
            .with_url(URL)
            .query_raw(query)
            .fetch_bytes(format)
            .unwrap()
            .collect()
            .await
            .unwrap_or_else(|e| panic!("server error for {query}: {e}"));
        bytes.to_vec()
    })
}

/// Tells whether the server is of the pinned version (`clickhouse-version`).
fn on_pinned_server() -> bool {
    let pinned = include_str!("../clickhouse-version")
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty() && !l.starts_with('#'))
        .unwrap();
    String::from_utf8(server_tsv("SELECT version()"))
        .unwrap()
        .trim()
        == pinned
}

/// The server's own answer for a query with these settings: its
/// TabSeparated text and 0, or no text and the exit code of its error.
fn server_answer(settings: &[(&str, &str)], query: &str) -> (String, i32) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let client = settings
            .iter()
            .fold(clickhouse::Client::default().with_url(URL), |c, (k, v)| {
                c.with_setting(*k, *v)
            });
        let result = match client.query_raw(query).fetch_bytes("TabSeparated") {
            Ok(mut cursor) => cursor.collect().await,
            Err(e) => Err(e),
        };
        match result {
            Ok(bytes) => (String::from_utf8(bytes.to_vec()).unwrap(), 0),
            Err(clickhouse::error::Error::BadResponse(message)) => {
                let code = crate::runner::server_error_code(&message)
                    .unwrap_or_else(|| panic!("no error code for {query}: {message}"));
                (String::new(), code % 256)
            }
            Err(e) => panic!("{query}: {e}"),
        }
    })
}

/// Runs the shim with `--query` and returns stdout, stderr and the exit code.
fn shim(query: &str) -> (String, String, i32) {
    let (out, err, code) = shim_bytes(query);
    (String::from_utf8_lossy(&out).into_owned(), err, code)
}

fn shim_bytes(query: &str) -> (Vec<u8>, String, i32) {
    shim_args_bytes(&[], query)
}

/// `shim` with more command-line arguments before `--query`.
fn shim_args(args: &[&str], query: &str) -> (String, String, i32) {
    let (out, err, code) = shim_args_bytes(args, query);
    (String::from_utf8_lossy(&out).into_owned(), err, code)
}

fn shim_args_bytes(args: &[&str], query: &str) -> (Vec<u8>, String, i32) {
    let mut argv = vec!["--host".to_owned(), "localhost".to_owned()];
    argv.extend(args.iter().map(|a| a.to_string()));
    argv.extend(["--query".to_owned(), query.to_owned()]);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run(&argv, &mut std::io::empty(), &mut out, &mut err);
    (out, String::from_utf8_lossy(&err).into_owned(), code)
}

/// For each expression, the text that the shim writes from the values that
/// clickhouse-rs decoded must be the same as the server's text.
#[test]
fn render_matches_server() {
    if !live() {
        return;
    }
    let exprs = [
        // Integers.
        "toInt8(-1), toUInt8(255), toInt64(-9223372036854775808), toUInt64(18446744073709551615)",
        "toInt128(-170141183460469231731687303715884105728), toUInt128(340282366920938463463374607431768211455)",
        "toInt256(-57896044618658097711785492504343953926634992332820282019728792003956564819968), toUInt256(115792089237316195423570985008687907853269984665640564039457584007913129639935)",
        "toInt256(-1), toInt256(0), toUInt256(10000000000000000000), toInt256('-12345678901234567890123')",
        // Floats.
        "arrayJoin([1e15, 1e21, 1.5e-7, 0.1 + 0.2, nan, inf, -inf, -0., 5e-324, 1e-6, 123456789012345680000])",
        "toFloat32(0.1), toFloat32(3.4028235e38), toFloat32(16777216), toFloat32(1e-7), toFloat32(-0.)",
        "toBFloat16(1.5), toBFloat16(0.1), toBFloat16(1e20), toBFloat16(-3.14159)",
        // Two shortest texts equally near the value (x.25 and x.75 in these
        // ranges): the server takes the even last digit.
        "toFloat32(3812504.25), toFloat64(2056305566268863.25)",
        "toFloat32(2097152 + number * 0.25), -toFloat32(4194300 - number * 0.25) FROM numbers(4096)",
        "toFloat64(pow(2, 50) + number * 0.25), toFloat64(pow(2, 52) - number * 0.5) FROM numbers(4096)",
        // Any bit pattern.
        "reinterpretAsFloat32(toUInt32(sipHash64(number) % 4294967296)), reinterpretAsFloat64(sipHash64(number, 1)) FROM numbers(20000)",
        "[reinterpretAsFloat32(toUInt32(sipHash64(number, 2) % 4294967296))], reinterpret(toUInt16(number), 'BFloat16') FROM numbers(65536)",
        // `0/0` and `sqrt(-1)` are NaN with the sign bit set; the server writes `nan`.
        "0/0, -(0/0), sqrt(-1), [0/0], tuple(0/0), toFloat32(0/0), toBFloat16(0/0), toNullable(0/0)",
        // Decimals.
        "toDecimal32(1.50, 2), toDecimal64(-0.001, 5), toDecimal128(100, 3), toDecimal256('1.5', 10)",
        "toDecimal32(0, 4), toDecimal64(-12345.6789, 4), toDecimal128('-0.00000000000000000001', 20)",
        "toDecimal256('-123456789012345678901234567890123456789.123456789', 30), toDecimal256(0, 0)",
        // Strings.
        "'a\\tb\\\\c\\nd''e\\0\\b\\f\\v\\x01\\r', toFixedString('ab', 4), '', 'ü€😀'",
        "unhex('FF00C3'), [unhex('FF')], toFixedString(unhex('FF'), 2)",
        // NULL and Bool.
        "true, false, CAST(NULL AS Nullable(String)), toNullable(1), CAST(NULL AS Nullable(Int32))",
        // Dates and times.
        "toDate('2020-01-02'), toDate32('1900-01-01'), toDate32('2299-12-31'), toDate('2149-06-06'), toDate('1970-01-01')",
        // A Date32 outside 0000-01-01 .. 9999-12-31.
        "toDate32('0000-01-01') - 1, toDate32('9999-12-31') + 1, [toDate32('0000-01-01') - 1000], toNullable(toDate32('9999-12-31') + 1000)",
        "toDateTime('2020-01-01 10:00:00', 'UTC'), toDateTime(0, 'UTC'), toDateTime(4294967295, 'UTC')",
        // A top-level `DateTime('tz')` comes as `DateTime` (see [native-datetime-timezone-lost] in
        // allowlist.txt); a nested one keeps its time zone.
        "[toDateTime('2020-01-01 10:00:00', 'Asia/Tokyo')], toNullable(toDateTime('2020-06-01 10:00:00', 'Europe/Amsterdam')), tuple(toDateTime('2020-01-01 10:00:00', 'America/New_York'))",
        "toDateTime64('2020-01-01 00:00:00.120', 3), toDateTime64('2020-01-01 00:00:00', 9, 'Asia/Tokyo'), toDateTime64('1969-12-31 23:59:59.99', 2, 'UTC')",
        "toDateTime64('1900-01-01 00:00:00', 3, 'UTC'), toDateTime64('2299-12-31 23:59:59.999999', 6, 'UTC'), toDateTime64('1677-09-21 00:12:44', 0, 'UTC'), toDateTime64('2262-04-11 23:47:16.854775807', 9, 'UTC'), toDateTime64('1677-09-21 00:12:44', 9, 'UTC')",
        "toDateTime64('1600-01-01 00:00:00', 3, 'UTC'), toDateTime64('2500-01-01 00:00:00', 3, 'UTC')",
        // Daylight saving time after 2099 (chrono-tz has no transitions there).
        "[toDateTime('2105-07-28 04:08:00', 'Europe/Amsterdam'), toDateTime('2101-03-01 04:08:00', 'Europe/Amsterdam')], toDateTime64('2200-07-28 04:08:00', 0, 'Europe/Amsterdam'), toNullable(toDateTime64('2299-07-28 04:08:00', 3, 'America/New_York'))",
        // Zones with transitions for single years (up to 2086), before and after March 1.
        "toDateTime64('2100-07-17 12:00:00', 0, 'Asia/Gaza'), [toDateTime64('2112-09-10 12:00:00', 0, 'Asia/Hebron')], toNullable(toDateTime64('2101-02-15 12:00:00', 3, 'Asia/Gaza')), tuple(toDateTime64('2104-02-29 12:00:00', 0, 'Europe/Amsterdam'))",
        // Fixed-offset time zones (`Fixed/UTC±HH:MM:SS`; `-` is west of UTC).
        "toDateTime64(0, 3, 'Fixed/UTC+14:00:00'), toDateTime64(0, 3, 'Fixed/UTC-14:00:00'), [toDateTime(0, 'Fixed/UTC+05:30:00')], tuple(toDateTime(1700000000, 'Fixed/UTC-08:00:00')), toNullable(toDateTime64(1700000000.5, 1, 'Fixed/UTC+05:45:00'))",
        // Values outside 0000-01-01 00:00:00 .. 9999-12-31 23:59:59 in the time zone of the
        // type: the server writes the nearest end of that range, with the fraction of the value.
        "reinterpret(toInt64(9223372036854775806), 'DateTime64(6, \\'UTC\\')'), reinterpret(toInt64(-9223372036854775808), 'DateTime64(3, \\'UTC\\')'), reinterpret(toInt64(9223372036854775807), 'DateTime64(0, \\'Asia/Tokyo\\')'), reinterpret(toInt64(-9223372036854775807), 'DateTime64(9, \\'America/New_York\\')')",
        "reinterpret(toInt64(253402304399), 'DateTime64(0, \\'Asia/Tokyo\\')'), reinterpret(toInt64(253402304399), 'DateTime64(0, \\'America/New_York\\')'), reinterpret(toInt64(-62167222800), 'DateTime64(0, \\'America/New_York\\')'), reinterpret(toInt64(-62167219200123), 'DateTime64(3, \\'UTC\\')'), reinterpret(toInt64(253402300800500), 'DateTime64(3, \\'UTC\\')')",
        "[reinterpret(toInt64(9223372036854775806), 'DateTime64(6, \\'Asia/Kolkata\\')')], toNullable(reinterpret(toInt64(-9223372036854775807), 'DateTime64(2, \\'Europe/Moscow\\')'))",
        "toTime('12:34:56'), toTime('-1:02:03'), toTime64('12:00:00.5', 3), toTime64('-00:00:01.1234567', 7), toTime64('00:00:01.12345678', 8), toTime64('100:00:00.123456789', 9)",
        "toTime(3600000), toTime64(3600000.5, 2), toTime(-3600000)",
        // Whole seconds above 999:59:59 with a fraction.
        "toTime64('999:59:59.123', 3) + 1, toTime64('-999:59:59.123', 3) - 1, [toTime64('999:59:59.99', 2) + 10], toNullable(toTime64('999:59:59.123456', 6) + 3600)",
        // UUID and IP addresses.
        "toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0'), toUUID('00000000-0000-0000-0000-000000000000')",
        "toIPv4('1.2.3.4'), toIPv4('255.255.255.255'), toIPv6('::ffff:1.2.3.4'), toIPv6('::1.2.3.4'), toIPv6('2001:db8::1'), toIPv6('::'), toIPv6('1:0:0:2:0:0:0:3')",
        // Arrays, tuples and maps.
        "[1, 2], ['a''b', NULL], [[1], []], [toDate('2020-01-01')], [toDateTime64('2020-01-01 00:00:00.5', 2)]",
        "(1, 'x', CAST(NULL AS Nullable(UInt8))), [(1, 'a')], (toInt128(1), toUInt256(2)), tuple(1)",
        "CAST((1, NULL) AS Tuple(Int32, LowCardinality(Nullable(String)))), [toLowCardinality(toNullable('x')), NULL]",
        "CAST((1, 'x') AS Nullable(Tuple(UInt8, String))), CAST(NULL AS Nullable(Tuple(UInt8, String)))",
        "[CAST((1, NULL) AS Tuple(UInt8, Nullable(String)))], tuple(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16)",
        "map('k', 1, 'a', 2, 'z', 3, 'b', 4), map(1, [2]), map('x', map('y', 1, 'a', 2)), map([1], 'a'), map(map(1, 2), 'b')",
        "[map('b', 1, 'a', 2)], (map('z', 1, 'y', 2), 1), map('k', NULL, 'j', 2)",
        "CAST('a' AS Enum8('a' = 1, 'b' = 2)), [CAST('b' AS Enum16('a' = -1000, 'b' = 2))], CAST('x''y' AS Enum8('x''y' = -128))",
        "toLowCardinality('x'), toLowCardinality(toNullable('y')), [toLowCardinality('z')], toLowCardinality(toNullable(1))",
        "INTERVAL 3 DAY, toIntervalSecond(-5), toIntervalMonth(1)",
        "(1.5, 2.5)::Point",
        "sumSimpleState(number), anySimpleState(toString(number)) FROM numbers(3)",
        // A tuple in a `SimpleAggregateFunction` has the encoding of the tuple.
        "CAST(([1, 2], [3, 4]) AS SimpleAggregateFunction(sumMap, Tuple(Array(UInt8), Array(UInt64))))",
        "CAST([(1, 'a'), (2, NULL)] AS SimpleAggregateFunction(groupArrayArray, Array(Tuple(UInt8, Nullable(String)))))",
        // Nullable with a null-map byte other than 1 (the server can send 2, 3, ...).
        "if(number % 5, NULL, toInt8OrZero(toString(number))) FROM numbers(6)",
        "number, toString(number), if(number % 2, NULL, number) FROM numbers(3)",
        "number, repeat('x', number % 7) FROM numbers(200000) WHERE number % 49999 = 0",
        "toLowCardinality(toString(number % 3)) FROM numbers(10)",
        // A column or alias named `format` is not the FORMAT clause.
        "1 AS format ORDER BY format DESC",
        "1 AS format ORDER BY format ASC",
        "format FROM (SELECT 1 AS format)",
        "1 AS format FROM numbers(1)",
        // `?` is not a bind placeholder.
        "'?', 1 ? 2 : 3",
    ];
    let mut failures = Vec::new();
    for expr in exprs {
        let query = format!("SELECT {expr}");
        let want = server_tsv(&query);
        let (got, err, code) = shim_bytes(&query);
        if code != 0 || got != want {
            failures.push(format!(
                "{query}\n  server: {:?}\n  shim:   {:?} (exit code {code}, stderr {err:?})",
                String::from_utf8_lossy(&want),
                String::from_utf8_lossy(&got),
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The TSV variants of the output format.
#[test]
fn output_formats() {
    if !live() {
        return;
    }
    let cases = [
        (
            "SELECT 1 AS a, 'x\\ty' AS `b c` FORMAT TSVWithNames",
            "a\tb c\n1\tx\\ty\n",
        ),
        (
            "SELECT 1 AS a, 'x\\ty' AS b FORMAT TabSeparatedWithNamesAndTypes",
            "a\tb\nUInt8\tString\n1\tx\\ty\n",
        ),
        ("SELECT 'x\\ty' FORMAT TSVRaw", "x\ty\n"),
        ("SELECT ['x\\ty'] FORMAT TSVRaw", "['x\\ty']\n"),
        // A top-level Enum label is not escaped either; a nested one is.
        (
            "SELECT CAST('a\\tb' AS Enum8('a\\tb' = 1)) FORMAT TSVRaw",
            "a\tb\n",
        ),
        (
            "SELECT CAST('a\\\\b\\nc' AS Nullable(Enum16('a\\\\b\\nc' = 1000))), \
             CAST(NULL AS Nullable(Enum8('a' = 1))), [CAST('a\\tb' AS Enum8('a\\tb' = 1))] \
             FORMAT TSVRaw",
            "a\\b\nc\t\\N\t['a\\tb']\n",
        ),
        ("SELECT 1 FORMAT Null", ""),
        ("SELECT 1 FORMAT `Null`", ""),
        ("SELECT 1 FORMAT tsv SETTINGS max_threads = 1", "1\n"),
        // A quoted format name with no space after FORMAT.
        ("SELECT 6 FORMAT`TSVWithNames`", "6\n6\n"),
        ("SELECT 6 FORMAT\"TSV\"", "6\n"),
        // `format result` in the select list is the column `format` with the
        // alias `result`, not the FORMAT clause.
        ("WITH 17 AS format SELECT format result", "17\n"),
        (
            "WITH 17 AS format SELECT format result FORMAT TSVWithNames",
            "result\n17\n",
        ),
        // A keyword as an alias or a name ends an operand: FORMAT after it is
        // the clause.
        ("SELECT 1 AS div FORMAT TSVWithNames", "div\n1\n"),
        (
            "SELECT number AS mod FROM numbers(1) ORDER BY mod FORMAT TSV",
            "0\n",
        ),
        ("SELECT 1 AS like, like FORMAT TSV", "1\t1\n"),
        ("SELECT 1 AS not FORMAT TSV", "1\n"),
        ("SELECT 1 AS select FORMAT TSV", "1\n"),
        ("SELECT 1 FORMAT “TSVWithNames”", "1\n1\n"),
        // FROM-first queries on a table named `format`.
        (
            "CREATE TEMPORARY TABLE format (x UInt8); INSERT INTO format VALUES (5); \
             FROM format t SELECT t.x; FROM format t; EXPLAIN FROM format t; \
             DESC FROM format t",
            "5\n5\nOutput: x\n\nReadFromMemoryStorage\n   Output: x\nx\tUInt8\t\t\t\t\t\n",
        ),
        // `format res` after `DISTINCT FROM` is the column `format` with the
        // alias `res`.
        (
            "SELECT 1 AS format, 1 IS DISTINCT FROM format res",
            "1\t0\n",
        ),
        // Text in Unicode quotes: no FORMAT clause and no end of statement.
        ("SELECT ‘FORMAT TSV;’", "FORMAT TSV;\n"),
        ("SELECT length(‘a;b’); SELECT 2", "3\n2\n"),
        // `select` and `from` where an operand starts are names; SELECT after
        // the DISTINCT of a set operator or after `|>` starts a query.
        ("SELECT 1 AS select, select FORMAT TSV", "1\t1\n"),
        (
            "WITH 2 AS format SELECT 2 INTERSECT DISTINCT SELECT format TSV",
            "2\n",
        ),
        ("FROM (SELECT 1 AS format) |> SELECT format TSV", "1\n"),
        ("WITH 1 AS select SELECT select FORMAT TSV", "1\n"),
        ("SELECT 1 AS from FORMAT TSV", "1\n"),
        ("WITH 1 AS from SELECT from FORMAT TSV", "1\n"),
        // The FROM of a FROM-first query after `CREATE ... AS`, and a word
        // after FORMAT that is not a format name: `format t` is the table
        // `format` with the alias `t`.
        (
            "EXPLAIN AST CREATE VIEW v AS FROM format t",
            "CreateQuery v (children 2)\n Identifier v\n SelectWithUnionQuery (children 1)\n  \
             ExpressionList (children 1)\n   SelectQuery (children 2)\n    \
             ExpressionList (children 1)\n     Asterisk\n    TablesInSelectQuery (children 1)\n     \
             TablesInSelectQueryElement (children 1)\n      TableExpression (children 1)\n       \
             TableIdentifier format (alias t)\n",
        ),
    ];
    for (query, want) in cases {
        let (got, err, code) = shim(query);
        assert_eq!((got.as_str(), code), (want, 0), "{query}: {err}");
    }
    let (_, err, code) = shim("SELECT 1 FORMAT JSONEachRow");
    assert_eq!(code, 1);
    assert!(
        err.contains("output format JSONEachRow is not supported"),
        "{err}"
    );
}

/// `FORMAT Null`: the statement goes to the server with its text, in the
/// session, and the shim writes nothing; an error of the query is reported.
/// For `EXPLAIN` the server ignores the clause and the shim writes the plan,
/// unless a `SET` turned `ignore_format_null_for_explain` off or the EXPLAIN
/// is in parentheses. A query with
/// `FORMAT Null` fills the query result cache for the next query. The values
/// are the output and the `system.query_log` rows of clickhouse-client 26.10.
#[test]
fn format_null() {
    if !live() {
        return;
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("shim_live_format_null_{}_{nanos}", std::process::id());
    let cached = format!(
        "SELECT count() FROM (SELECT number FROM numbers(3) SETTINGS use_query_cache = 1, \
         query_cache_min_query_runs = 0, query_cache_tag = '{name}')"
    );
    let script = [
        "CREATE TEMPORARY TABLE null_t (x UInt8);".to_owned(),
        "INSERT INTO null_t VALUES (1), (2);".to_owned(),
        "SELECT x FROM null_t FORMAT Null;".to_owned(),
        "SELECT throwIf(x = 2) FROM null_t FORMAT Null; \
         -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }"
            .to_owned(),
        "EXPLAIN SELECT 1 FORMAT Null;".to_owned(),
        "SET ignore_format_null_for_explain = 0;".to_owned(),
        "EXPLAIN SELECT 2 FORMAT Null;".to_owned(),
        "SET ignore_format_null_for_explain = 1;".to_owned(),
        "EXPLAIN SELECT 3 FORMAT Null;".to_owned(),
        // In parentheses, EXPLAIN is a SELECT, for which the server does not
        // ignore the clause.
        "(EXPLAIN SELECT 11) FORMAT Null;".to_owned(),
        format!("{cached} FORMAT Null;"),
        format!("{cached};"),
        format!("SELECT count() FROM system.query_cache WHERE tag = '{name}' AND is_subquery = 1;"),
        format!("SYSTEM DROP QUERY CACHE TAG '{name}';"),
        "SELECT 4;".to_owned(),
    ]
    .join("\n");
    let (got, err, code) = shim_args(&[&format!("--log_comment={name}")], &script);
    let plan = |q: &str| String::from_utf8(server_tsv(q)).unwrap();
    let want = format!(
        "{}{}3\n1\n4\n",
        plan("EXPLAIN SELECT 1"),
        plan("EXPLAIN SELECT 3")
    );
    assert_eq!((got, code), (want, 0), "{err}");

    server_tsv("SYSTEM FLUSH LOGS");
    let logged = server_tsv(&format!(
        "SELECT type, query FROM system.query_log WHERE log_comment = '{name}' \
         AND type != 'QueryStart' AND query ILIKE '%FORMAT Null%' \
         ORDER BY event_time_microseconds"
    ));
    assert_eq!(
        String::from_utf8(logged).unwrap(),
        format!(
            "QueryFinish\tSELECT x FROM null_t FORMAT Null;\n\
             ExceptionWhileProcessing\tSELECT throwIf(x = 2) FROM null_t FORMAT Null;\n\
             QueryFinish\tEXPLAIN SELECT 1 FORMAT Null;\n\
             QueryFinish\tEXPLAIN SELECT 2 FORMAT Null;\n\
             QueryFinish\tEXPLAIN SELECT 3 FORMAT Null;\n\
             QueryFinish\t(EXPLAIN SELECT 11) FORMAT Null;\n\
             QueryFinish\t{} FORMAT Null;\n",
            cached.replace('\'', "\\'")
        )
    );

    let (got, err, code) = shim("SELECT throwIf(number = 3) FROM numbers(10) FORMAT Null");
    assert_eq!((got.as_str(), code), ("", 395 % 256), "{err}");
    assert!(err.contains("FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"), "{err}");

    // The setting in a SETTINGS clause is not followed (clickhouse-client
    // writes the plan of `SELECT 12`): the program stops with an error, and
    // does not drop the plan without a message.
    let (got, err, code) = shim(
        "SET ignore_format_null_for_explain = 0; \
         EXPLAIN SELECT 12 SETTINGS ignore_format_null_for_explain = 1 FORMAT Null; SELECT 'b'",
    );
    assert_eq!((got.as_str(), code), ("", 1), "{err}");
    assert!(
        err.contains("the server sent a result for a FORMAT Null query"),
        "{err}"
    );
}

/// The header lines (names, types): a Raw format writes them without
/// escapes, as its rows. Contrast: TSVWithNames escapes the header.
#[test]
fn header_of_format() {
    if !live() {
        return;
    }
    let select = "SELECT 1 AS `a\\tb\\\\c'd`, 'x' AS `é\\nf`, \
                  CAST('a' AS Enum8('a\\tb' = 1, 'a' = 2)) AS e";
    let formats = [
        "TSVWithNames",
        "TSVWithNamesAndTypes",
        "TSVRawWithNames",
        "TabSeparatedRawWithNamesAndTypes",
        "RawWithNames",
    ];
    let mut failures = Vec::new();
    for format in formats {
        let query = format!("{select} FORMAT {format}");
        let want = server_output(select, format);
        let (got, err, code) = shim_bytes(&query);
        if code != 0 || got != want {
            failures.push(format!(
                "{format}\n  server: {:?}\n  shim:   {:?} (exit code {code}, stderr {err:?})",
                String::from_utf8_lossy(&want),
                String::from_utf8_lossy(&got),
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// `SET`, `USE` and temporary tables last for the whole invocation, also
/// after an error that a test hint expects.
#[test]
fn session_state() {
    if !live() {
        return;
    }
    let script = [
        "SET max_threads = 3;",
        "SELECT throwIf(1); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }",
        "SELECT getSetting('max_threads');",
        "CREATE TEMPORARY TABLE t (x UInt8);",
        "INSERT INTO t VALUES (1), (2);",
        "INSERT INTO t FORMAT TSV",
        "3",
        "",
        "INSERT INTO t FORMAT CSV",
        "4",
        "5",
        "",
        "SELECT sum(x) FROM t;",
        "USE system;",
        "SELECT currentDatabase();",
        "SELECT 1 FROM one;",
    ]
    .join("\n");
    let (got, err, code) = shim(&script);
    assert_eq!((got.as_str(), code), ("3\n15\nsystem\n1\n", 0), "{err}");

    // Comments between the tokens of SET and USE, and a quoted setting name.
    // The SET replaces the command-line setting for the next queries.
    let script = [
        "SET /* q */ max_threads=3;",
        "SELECT getSetting('max_threads');",
        "SET `max_insert_threads` = 7;",
        "SELECT getSetting('max_insert_threads');",
        "USE /* switch */ system;",
        "SELECT currentDatabase();",
    ]
    .join("\n");
    let (got, err, code) = shim_args(&["--max_threads=2", "--max_insert_threads=5"], &script);
    assert_eq!((got.as_str(), code), ("3\n7\nsystem\n", 0), "{err}");

    // A name and a value in Unicode quotes.
    let script = [
        "SET “max_threads” = ‘4’;",
        "SELECT getSetting('max_threads');",
        "USE “system”;",
        "SELECT currentDatabase();",
    ]
    .join("\n");
    let (got, err, code) = shim_args(&["--max_threads=2"], &script);
    assert_eq!((got.as_str(), code), ("4\nsystem\n", 0), "{err}");
}

/// A server exception after some blocks of the result: as clickhouse-client,
/// the shim writes the rows of the blocks before the error, after the echo of
/// the statement. The values are the output of clickhouse-client 26.10.
#[test]
fn rows_before_a_late_error() {
    if !live() {
        return;
    }
    // 156 blocks of 1024 rows come before the block with 160000.
    let (got, err, code) = shim(
        "SELECT number + throwIf(number = 160000) AS n FROM numbers(180000) \
         SETTINGS max_block_size = 1024, max_threads = 1",
    );
    assert_eq!(code, 395 % 256, "stderr: {err}");
    assert!(err.contains("FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"), "{err}");
    let want: String = (0..159_744).map(|n| format!("{n}\n")).collect();
    assert!(
        got == want,
        "{} lines, want {}; last {:?}",
        got.lines().count(),
        want.lines().count(),
        got.lines().last()
    );

    let script = "-- { echo }\nSELECT number + throwIf(number = 2048) FROM numbers(4096) \
                  SETTINGS max_block_size = 1024, max_threads = 1; \
                  -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }\nSELECT 5;";
    let (got, err, code) = shim(script);
    let rows: String = (0..2048).map(|n| format!("{n}\n")).collect();
    let (head, tail) = script.split_once("\nSELECT 5;").unwrap();
    let want = format!("{head}\n{rows}SELECT 5;{tail}\n5\n");
    assert_eq!(code, 0, "stderr: {err}");
    assert!(got == want, "got {:?}", &got[..got.len().min(400)]);
}

/// `BACKUP` and `RESTORE` return the id and the status of the operation.
#[test]
fn backup_and_restore() {
    if !live() {
        return;
    }
    let table = OwnTable::new("shim_live_backup");
    let t = table.name();
    let script = [
        format!("CREATE TABLE {t} (x UInt8) ENGINE = Memory;"),
        format!("INSERT INTO {t} VALUES (7);"),
        format!("BACKUP TABLE {t} TO Memory('{t}');"),
        format!("DROP TABLE {t};"),
        format!("RESTORE TABLE {t} FROM Memory('{t}');"),
        format!("SELECT x FROM {t};"),
        format!("BACKUP TABLE {t} TO Null FORMAT Null;"),
    ]
    .join("\n");
    let (got, err, code) = shim(&script);
    assert_eq!(code, 0, "{err}");
    let lines: Vec<&str> = got.lines().collect();
    let status = |line: &str| {
        let (id, status) = line.split_once('\t')?;
        (id.len() == 36 && id.bytes().all(|c| c == b'-' || c.is_ascii_hexdigit()))
            .then(|| status.to_owned())
    };
    assert_eq!(lines.len(), 3, "{got:?}");
    assert_eq!(
        status(lines[0]).as_deref(),
        Some("BACKUP_CREATED"),
        "{got:?}"
    );
    assert_eq!(status(lines[1]).as_deref(), Some("RESTORED"), "{got:?}");
    assert_eq!(lines[2], "7", "{got:?}");

    let (got, err, code) = shim("BACKUP TABLE system.one TO Null");
    assert_eq!(code, 0, "{err}");
    assert!(
        got.ends_with("\tBACKUP_CREATED\n") && got.lines().count() == 1,
        "{got:?}"
    );
}

#[test]
fn errors() {
    if !live() {
        return;
    }
    // An unexpected error stops the script, writes the error name to
    // stderr, and sets the exit code to the error code.
    let (got, err, code) = shim("SELECT 1; SELECT * FROM no_such_table_xyz; SELECT 2;");
    assert_eq!(got, "1\n");
    assert_eq!(code, 60);
    assert!(err.contains("UNKNOWN_TABLE"), "{err}");

    // A query that succeeds although the hint expects an error.
    let (_, err, code) = shim("SELECT 1; -- { serverError UNKNOWN_TABLE }");
    assert_ne!(code, 0);
    assert!(err.contains("expected serverError UNKNOWN_TABLE"), "{err}");

    // A different error than the hint expects.
    let (_, err, code) = shim("SELECT * FROM no_such_table_xyz; -- { serverError SYNTAX_ERROR }");
    assert_eq!(code, 60, "stderr: {err}");

    // A syntax error satisfies a clientError hint, and is not echoed.
    let (got, err, code) =
        shim("-- { echo }\nSELECT 1;\nSELEC 2; -- { clientError SYNTAX_ERROR }\nSELECT 3;");
    assert_eq!(
        (got.as_str(), code),
        ("-- { echo }\nSELECT 1;\n1\nSELECT 3;\n3\n", 0),
        "{err}"
    );
    // An empty quoted format name and an EXPLAIN with no statement are
    // syntax errors of the server, as with clickhouse-client.
    let (got, err, code) = shim(
        "SELECT 1 FORMAT “”; -- { clientError SYNTAX_ERROR }\n\
         EXPLAIN FORMAT JSON; -- { clientError SYNTAX_ERROR }\nSELECT 2;",
    );
    assert_eq!((got.as_str(), code), ("2\n", 0), "{err}");

    // FORMAT before a word that is not a format name stays in the query: the
    // server reports the error. On the pinned server the code is the one of
    // clickhouse-client (47: the column `format` with the alias `res`; 73:
    // `EXISTS FROM` asks for the table `FROM`, then FORMAT t). An expression
    // alone (`implicit_select`) has no FORMAT clause (62). On a server of
    // another version (the version trial of the workflow), the shim must give
    // the answer of that server for the same text: 26.11 explains the first
    // query.
    let pinned = on_pinned_server();
    let none: &[(&str, &str)] = &[];
    let implicit_select: &[(&str, &str)] = &[("implicit_select", "1")];
    let cases = [
        (
            none,
            "EXPLAIN SYNTAX CREATE TABLE select ENGINE = Memory AS SELECT format res",
            47,
        ),
        (none, "EXISTS FROM format t", 73),
        (none, "SELECT 1 FORMAT NoSuchFormat", 73),
        (none, "SELECT 1 FORMAT JSONAsString", 399 % 256),
        (implicit_select, "1 + 2 FORMAT TSVWithNames", 62),
    ];
    for (settings, query, code_on_pinned) in cases {
        let script: String = settings
            .iter()
            .map(|(name, value)| format!("SET {name} = {value}; "))
            .chain([query.to_owned()])
            .collect();
        let want = if pinned {
            (String::new(), code_on_pinned)
        } else {
            server_answer(settings, query)
        };
        let (got, err, code) = shim(&script);
        assert_eq!((got, code), want, "{query}: {err}");
    }

    // A `;` in parentheses ends a statement that does not parse. As
    // clickhouse-client, the hint on its line is satisfied and the
    // statements after that line run.
    let (got, err, code) = shim("SELECT (1; -- { clientError SYNTAX_ERROR }\nSELECT 93;");
    assert_eq!((got.as_str(), code), ("93\n", 0), "{err}");
    let (got, err, code) =
        shim("SELECT (1 -- { clientError SYNTAX_ERROR }\nSELECT 93;\nSELECT 94;");
    assert_eq!((got.as_str(), code), ("94\n", 0), "{err}");

    // A syntax error in the argument of `formatQuery` comes after the
    // statement parsed, so clickhouse-client echoes the statement.
    let script =
        "-- { echo }\nSELECT formatQuery('SELECT 1 +'); -- { serverError SYNTAX_ERROR }\nSELECT 3;";
    let (got, err, code) = shim(script);
    assert_eq!(
        (got.as_str(), code),
        (format!("{script}\n3\n").as_str(), 0),
        "{err}"
    );

    // A Poco exception has no `Code: N.` prefix in its text
    // (`Poco::Exception. Code: 1000, ...`), but satisfies its hint.
    let (got, err, code) = shim(
        "SELECT * FROM url('http://127.0.0.1:1337/? HTTP/1.1\\r\\nTest: test', CSV, 'c String'); -- { serverError POCO_EXCEPTION }\nSELECT 1;",
    );
    assert_eq!((got.as_str(), code), ("1\n", 0), "{err}");

    // An exception in the middle of the result.
    let (_, err, code) =
        shim("SELECT throwIf(number = 100000) FROM numbers(200000) SETTINGS max_block_size = 1000");
    assert_eq!(code, 395 % 256, "stderr: {err}");
}

/// Statement forms that the ClickHouse lexer accepts: `//` comments, Unicode
/// whitespace before the keyword, and `KILL`, which returns rows.
#[test]
fn statement_forms() {
    if !live() {
        return;
    }
    let (got, err, code) = shim("SELECT 1; // μs\nSELECT 2 // x;\n;");
    assert_eq!((got.as_str(), code), ("1\n2\n", 0), "{err}");

    let (got, err, code) =
        shim("\u{0085}\u{00A0} \u{2000}\u{2028}SELECT\u{2029}\u{3000}3\u{FEFF};");
    assert_eq!((got.as_str(), code), ("3\n", 0), "{err}");

    // Inline data goes byte for byte: the space at the end of the last row
    // is part of the value.
    let (got, err, code) = shim(
        "CREATE TEMPORARY TABLE t (s String);\nINSERT INTO t FORMAT TSV\nA\nAB \n\nSELECT hex(s) FROM t;",
    );
    assert_eq!((got.as_str(), code), ("41\n414220\n", 0), "{err}");

    // Where the INSERT data ends, as clickhouse-client 26.10: an INSERT of a
    // query (SELECT, a query in parentheses, FROM-first) without `input` ends
    // at `;`; the empty line is looked for after one line end (here the data
    // `\nSELECT 3;` is not CSV: 117); the data of `FORMAT values` (not
    // `Values`) ends at an empty line; the data of the last INSERT goes to
    // the end of the text; a table named `format` with VALUES and no data:
    // 108.
    let cases = [
        (
            "INSERT INTO t SELECT 1 FROM numbers(1) FORMAT CSV ;\nSELECT 7;",
            "7\n",
            0,
        ),
        ("INSERT INTO t FORMAT CSV\n\nSELECT 3;", "", 117),
        (
            "INSERT INTO t (SELECT 1) FORMAT CSV ;\nSELECT 7;\nSELECT count() FROM t;",
            "7\n1\n",
            0,
        ),
        (
            "INSERT INTO t FROM numbers(1) FORMAT CSV ;\nSELECT 7;\nSELECT count() FROM t;",
            "7\n1\n",
            0,
        ),
        (
            "INSERT INTO `t` FORMAT CSV\n1\n2\n\nINSERT INTO t -- rows.\nFORMAT CSV\n3\n\n\
             SELECT count() FROM t;",
            "3\n",
            0,
        ),
        (
            "CREATE TEMPORARY TABLE s (select UInt8);\nINSERT INTO s (select) FORMAT CSV\n1\n2\n\n\
             SELECT count() FROM s;",
            "2\n",
            0,
        ),
        (
            "INSERT INTO t FORMAT values (1);\nSELECT 7;\n\nSELECT 8;\nSELECT count() FROM t;",
            "8\n1\n",
            0,
        ),
        ("INSERT INTO t FORMAT Values\n\n", "", 0),
        ("INSERT INTO t FORMAT Values /* c */\n", "", 0),
        (
            "CREATE TEMPORARY TABLE format (x UInt8);\nINSERT INTO format VALUES -- c\n",
            "",
            108,
        ),
    ];
    for (script, want, want_code) in cases {
        let script = format!("CREATE TEMPORARY TABLE t (x UInt8);\n{script}");
        let (got, err, code) = shim(&script);
        assert_eq!((got.as_str(), code), (want, want_code), "{script:?}: {err}");
    }
}

/// `KILL MUTATION` returns rows. Two runs at the same time (for example, of
/// this test on one server) each use and drop only their own table.
#[test]
fn kill_mutation() {
    if !live() {
        return;
    }
    let runs: Vec<_> = (0..2)
        .map(|_| {
            std::thread::spawn(|| {
                let table = OwnTable::new("shim_live_kill");
                let t = table.name();
                // The mutation cannot finish ('x' is not a number), so it
                // waits until KILL MUTATION stops it, and KILL MUTATION writes
                // it as a row.
                let script = [
                    format!("CREATE TABLE {t} (v String) ENGINE = MergeTree ORDER BY tuple();"),
                    format!("INSERT INTO {t} VALUES ('x');"),
                    format!(
                        "ALTER TABLE {t} MODIFY COLUMN v UInt64 SETTINGS mutations_sync = 2; \
                         -- {{ serverError UNFINISHED }}"
                    ),
                    format!("KILL MUTATION WHERE database = currentDatabase() AND table = '{t}';"),
                ]
                .join("\n");
                let (got, err, code) = shim(&script);
                assert_eq!(code, 0, "{err}");
                assert!(
                    got.starts_with(&format!("waiting\tdefault\t{t}\tmutation_2.txt\t"))
                        && got.lines().count() == 1,
                    "{got:?}"
                );
            })
        })
        .collect();
    for run in runs {
        run.join().unwrap();
    }
}

/// Runs the shim with these arguments and this stdin, and returns stdout,
/// stderr and the exit code.
fn shim_stdin(args: &[&str], stdin: &[u8]) -> (String, String, i32) {
    let mut argv = vec!["--host".to_owned(), "localhost".to_owned()];
    argv.extend(args.iter().map(|a| a.to_string()));
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run(&argv, &mut &stdin[..], &mut out, &mut err);
    (
        String::from_utf8_lossy(&out).into_owned(),
        String::from_utf8_lossy(&err).into_owned(),
        code,
    )
}

/// An INSERT with no data in the query text takes its data from stdin, as in
/// clickhouse-client (`clickhouse-client --query 'INSERT ... FORMAT CSV' <
/// file`). With no data there either, it fails with NO_DATA_TO_INSERT, unless
/// `throw_if_no_data_to_insert` is 0. The values are the results of
/// clickhouse-client 26.10 for the same input.
#[test]
fn insert_data_from_stdin() {
    if !live() {
        return;
    }
    let table = OwnTable::new("shim_live_stdin");
    let t = table.name();
    let rows = || String::from_utf8(server_tsv(&format!("SELECT v FROM {t} ORDER BY v"))).unwrap();
    let (_, err, code) = shim(&format!("CREATE TABLE {t} (v UInt8) ENGINE = Memory"));
    assert_eq!(code, 0, "{err}");

    let insert = format!("INSERT INTO {t} FORMAT CSV");
    let (got, err, code) = shim_stdin(&["--query", &insert], b"11\n13\n");
    assert_eq!((got.as_str(), code), ("", 0), "{err}");
    assert_eq!(rows(), "11\n13\n");

    for (query, data) in [
        (format!("INSERT INTO {t} VALUES"), &b"(5),(6)"[..]),
        (
            format!("INSERT INTO {t} SELECT v + 1 FROM input('v UInt8') FORMAT CSV"),
            b"31\n",
        ),
        // Binary data, not UTF-8.
        (format!("INSERT INTO {t} FORMAT RowBinary"), b"\xff\x07"),
        // Not an INSERT with data: stdin is not read.
        (format!("INSERT INTO {t} SELECT 41"), b"99\n"),
    ] {
        let (_, err, code) = shim_stdin(&["--query", &query], data);
        assert_eq!(code, 0, "{query}: {err}");
    }
    assert_eq!(rows(), "5\n6\n7\n11\n13\n32\n41\n255\n");

    // A query other than an INSERT does not read stdin.
    let (got, err, code) = shim_stdin(&["--query", "SELECT 1"], b"garbage");
    assert_eq!((got.as_str(), code), ("1\n", 0), "{err}");

    // Several statements: the INSERT with no data reads stdin.
    let script = format!("INSERT INTO {t} VALUES; SELECT count() FROM {t}");
    let (got, err, code) = shim_stdin(&["--query", &script], b"(71)");
    assert_eq!((got.as_str(), code), ("9\n", 0), "{err}");

    // No data in stdin.
    let (_, err, code) = shim_stdin(&["--query", &insert], b"");
    assert_eq!(code, 108, "{err}");
    assert!(
        err.contains("No data to insert") && err.contains("(NO_DATA_TO_INSERT)"),
        "{err}"
    );
    let (_, err, code) = shim_stdin(&["--throw_if_no_data_to_insert=0", "--query", &insert], b"");
    assert_eq!(code, 0, "{err}");

    // The queries come from stdin, so an INSERT has no data in stdin.
    let script = format!(
        "INSERT INTO {t} VALUES; -- {{ clientError NO_DATA_TO_INSERT }}\n\
         SET throw_if_no_data_to_insert = 0;\n\
         INSERT INTO {t} VALUES;\n\
         SELECT count() FROM {t};\n"
    );
    let (got, err, code) = shim_stdin(&[], script.as_bytes());
    assert_eq!((got.as_str(), code), ("9\n", 0), "{err}");
    let script = format!("SELECT 2;\nINSERT INTO {t} FORMAT CSV\n");
    let (got, err, code) = shim_stdin(&[], script.as_bytes());
    assert_eq!((got.as_str(), code), ("2\n", 108), "{err}");

    // NO_DATA_TO_INSERT comes from the program, not from the server: it
    // satisfies a clientError or error hint, but not a serverError hint
    // (clickhouse-client: "Expected server error code '108' but got no server
    // error", exit 108).
    for (hint, want) in [
        ("clientError", ("8\n", 0)),
        ("error", ("8\n", 0)),
        ("serverError", ("", 108)),
    ] {
        let script =
            format!("INSERT INTO {t} VALUES; -- {{ {hint} NO_DATA_TO_INSERT }}\nSELECT 8;\n");
        let (got, err, code) = shim_stdin(&[], script.as_bytes());
        assert_eq!((got.as_str(), code), want, "{hint}: {err}");
    }
    // A `;` just after `FORMAT Values` is a syntax error, not an INSERT
    // with no data.
    let script =
        format!("INSERT INTO {t} FORMAT Values; -- {{ clientError SYNTAX_ERROR }}\nSELECT 7;\n");
    let (got, err, code) = shim_stdin(&[], script.as_bytes());
    assert_eq!((got.as_str(), code), ("7\n", 0), "{err}");
    let (_, err, code) = shim_stdin(&["--query", &format!("INSERT INTO {t} FORMAT Values")], b"");
    assert_eq!(code, 108, "{err}");
    // A comment after `FORMAT Values` is data (no rows); a `;` just after
    // any format name is a syntax error, and the next statement runs.
    let script = format!("SELECT 1;\nINSERT INTO {t} FORMAT Values -- c");
    let (got, err, code) = shim_stdin(&[], script.as_bytes());
    assert_eq!((got.as_str(), code), ("1\n", 0), "{err}");
    let script =
        format!("INSERT INTO {t} FORMAT CSV; -- {{ clientError SYNTAX_ERROR }}\nSELECT 7;\n");
    let (got, err, code) = shim_stdin(&[], script.as_bytes());
    assert_eq!((got.as_str(), code), ("7\n", 0), "{err}");
    assert_eq!(rows(), "5\n6\n7\n11\n13\n32\n41\n71\n255\n");
}

/// Statements that the shim reads as the ClickHouse lexer and the parser of
/// INSERT (`ParserInsertQuery`) do. The values are the results of
/// clickhouse-client 26.10 for the same input.
#[test]
fn lexer_and_insert_forms() {
    if !live() {
        return;
    }
    let table = OwnTable::new("shim_live_forms");
    let t = table.name();
    let rows = || String::from_utf8(server_tsv(&format!("SELECT v FROM {t} ORDER BY v"))).unwrap();
    let (_, err, code) = shim(&format!("CREATE TABLE {t} (v String) ENGINE = Memory"));
    assert_eq!(code, 0, "{err}");

    // The format name is the next token after FORMAT, also after a comment,
    // in quotes or after Unicode whitespace: the data ends at the empty line,
    // and the next statement runs.
    let script = format!(
        "INSERT INTO {t} FORMAT /* rows */ CSV\none\n\n\
         INSERT INTO {t} FORMAT \"CSV\"\ntwo\n\n\
         INSERT INTO {t} FORMAT\u{00A0}CSV\nthree\n\n\
         SELECT count() FROM {t};\n"
    );
    let (got, err, code) = shim_stdin(&[], script.as_bytes());
    assert_eq!((got.as_str(), code), ("3\n", 0), "{err}");
    assert_eq!(rows(), "one\nthree\ntwo\n");

    // An INSERT of a FROM-first query with `input`, also with a table named
    // `infile` in the query, reads stdin.
    for (query, data) in [
        (
            format!("INSERT INTO {t} FROM input('v String') SELECT v FORMAT CSV"),
            &b"four\n"[..],
        ),
        (
            format!(
                "INSERT INTO {t} WITH infile AS (SELECT 1) SELECT r.v FROM infile CROSS JOIN input('v String') AS r FORMAT CSV"
            ),
            b"five\n",
        ),
        (
            format!("INSERT INTO {t} SELECT v FROM input('v String') ORDER BY ALL FORMAT CSV"),
            b"six\n",
        ),
        (
            format!("INSERT INTO {t} FROM input('v String') SELECT v AS format FORMAT CSV"),
            b"seven\n",
        ),
        (
            format!("INSERT INTO {t} FROM input('format String') SELECT ALL format FORMAT CSV"),
            b"eight\n",
        ),
    ] {
        let (got, err, code) = shim_stdin(&["--query", &query], data);
        assert_eq!((got.as_str(), code), ("", 0), "{query}: {err}");
    }
    assert_eq!(rows(), "eight\nfive\nfour\none\nseven\nsix\nthree\ntwo\n");

    // An INSERT that the parser refuses goes to the server, also with no
    // data and `throw_if_no_data_to_insert` 0.
    for query in [
        format!("INSERT INTO {t} typo VALUES"),
        format!("INSERT INTO default.{t}.x VALUES"),
    ] {
        let (_, err, code) =
            shim_stdin(&["--throw_if_no_data_to_insert=0", "--query", &query], b"");
        assert_eq!(code, 62, "{query}: {err}");
    }

    // `*` after an operand is the multiplication, and after `TOP 1` or
    // `DISTINCT ON (...)` the asterisk; `$` is a letter of a word; the escapes
    // of a quoted name.
    for (query, want) in [
        ("WITH 3 AS format SELECT 2 * format TSV", ("6\n", 0)),
        ("SELECT TOP 1 * FORMAT TSV", ("0\n", 0)),
        ("SELECT DISTINCT ON (dummy) * FORMAT TSV", ("0\n", 0)),
        ("SELECT 6 AS f$format TSV", ("", 62)),
        ("SELECT 1 AS a$x$; SELECT 2 AS b$x$", ("1\n2\n", 0)),
        ("SELECT 1 FORMAT `T\\x53VWithNames`", ("1\n1\n", 0)),
        (
            "USE `sys\\x74em`; SELECT currentDatabase()",
            ("system\n", 0),
        ),
    ] {
        let (got, err, code) = shim(query);
        assert_eq!((got.as_str(), code), want, "{query}: {err}");
    }

    // An INSERT after a WITH clause, and an INSERT with a quoted name of
    // `input`: the data ends at the empty line, and the next statement runs.
    // (The values are those of clickhouse-client 26.10.)
    let script = "CREATE TEMPORARY TABLE w (s String);\n\
         WITH 1 AS x INSERT INTO w FORMAT TSV\none\n\n\
         SELECT 77;\n\
         INSERT INTO w SELECT * FROM `input`('s String') FORMAT TSV\ntwo\n\n\
         INSERT INTO w SELECT * FROM \"input\"('s String') FORMAT TSV\nthree\n\n\
         WITH 1 AS x INSERT INTO w VALUES ('four');\n\
         SELECT arraySort(groupArray(s)) FROM w;\n";
    let (got, err, code) = shim_stdin(&[], script.as_bytes());
    assert_eq!(
        (got.as_str(), code),
        ("77\n['four','one','three','two']\n", 0),
        "{err}"
    );
    let other = OwnTable::new("shim_live_with_insert");
    let w = other.name();
    let (_, err, code) = shim(&format!("CREATE TABLE {w} (v String) ENGINE = Memory"));
    assert_eq!(code, 0, "{err}");
    let query = format!("WITH 1 AS x INSERT INTO {w} FORMAT CSV");
    let (got, err, code) = shim_stdin(&["--query", &query], b"nine\n");
    assert_eq!((got.as_str(), code), ("", 0), "{query}: {err}");
    assert_eq!(server_tsv(&format!("SELECT v FROM {w}")), b"nine\n");

    // The shim does not remove a FORMAT clause where the server refuses the
    // text (two clauses), and a name after the `.` of a name is not the
    // clause.
    for (query, want) in [
        ("SELECT 99 FORMAT Native FORMAT TSV", ("", 62)),
        (
            "SELECT 1 FORMAT TSV SETTINGS max_threads = 1 FORMAT TSV",
            ("", 62),
        ),
        (
            "FROM (SELECT 7 AS format) AS t SELECT t. /* gap */ format TSV",
            ("7\n", 0),
        ),
        ("SELECT 2. format TSV", ("2\n", 0)),
        ("SELECT 2.format TSV", ("", 62)),
        (
            "SELECT 1 FORMAT TSV SETTINGS max_threads = 1 UNION ALL SELECT 2",
            ("", 62),
        ),
        (
            "EXPLAIN AST SELECT 1 FORMAT TSV FORMAT TSV FORMAT TSV",
            ("", 62),
        ),
        (
            "SELECT 1 FORMAT TSV SETTINGS log_comment = x'41'",
            ("1\n", 0),
        ),
        (
            "SET param_n = 'abc'; \
             SELECT 2 FORMAT TSV SETTINGS log_comment = {n:LowCardinality(String)}",
            ("2\n", 0),
        ),
        (
            "CREATE TEMPORARY TABLE w (s String); \
             WITH 1 AS select INSERT INTO w FORMAT TSV\none\n\n\
             SELECT 77; SELECT groupArray(s) FROM w",
            ("77\n['one']\n", 0),
        ),
    ] {
        let (got, err, code) = shim(query);
        assert_eq!((got.as_str(), code), want, "{query}: {err}");
    }

    // `EXPLAIN AST` keeps the FORMAT clause of the explained query: the shim
    // removes only the last clause, and writes the plan of the server.
    let plan = String::from_utf8(server_tsv("EXPLAIN AST SELECT 1 FORMAT TSV")).unwrap();
    assert!(plan.contains("Identifier TSV"), "{plan}");
    let (got, err, code) = shim("EXPLAIN AST SELECT 1 FORMAT TSV FORMAT TSV");
    assert_eq!((got.as_str(), code), (plan.as_str(), 0), "{err}");

    // In an EXPLAIN of an INSERT, the INSERT keeps its FORMAT.
    let explained =
        format!("EXPLAIN SYNTAX INSERT INTO {w} SELECT * FROM input('s String') FORMAT TSV");
    let plan = String::from_utf8(server_tsv(&explained)).unwrap();
    assert!(plan.ends_with("FORMAT TSV\n"), "{plan}");
    let (got, err, code) = shim(&format!("{explained} FORMAT TSV"));
    assert_eq!((got.as_str(), code), (plan.as_str(), 0), "{err}");
}

/// A table of one test run, with a name that no other run uses. Dropped at the
/// end of the test, also when the test fails.
struct OwnTable(String);

impl OwnTable {
    fn new(prefix: &str) -> Self {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self(format!("{prefix}_{}_{nanos}_{n}", std::process::id()))
    }

    fn name(&self) -> &str {
        &self.0
    }
}

impl Drop for OwnTable {
    fn drop(&mut self) {
        let _ = shim(&format!("DROP TABLE IF EXISTS {}", self.0));
    }
}

/// `formats.rs` lists the output formats of the pinned server. On a server
/// of another version (a trial run) the list can differ, so the test checks
/// only the pinned version.
#[test]
fn format_names_match_server() {
    if !live() {
        return;
    }
    let pinned = include_str!("../clickhouse-version")
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty() && !l.starts_with('#'))
        .unwrap();
    let version = String::from_utf8(server_tsv("SELECT version()")).unwrap();
    if version.trim() != pinned {
        eprintln!(
            "skipped: the server is {}, formats.rs is of {pinned}",
            version.trim()
        );
        return;
    }
    let names = String::from_utf8(server_tsv(
        "SELECT DISTINCT lower(name) AS n FROM system.formats WHERE is_output ORDER BY n",
    ))
    .unwrap();
    let names: Vec<&str> = names.lines().collect();
    assert_eq!(
        names,
        crate::formats::FORMAT_NAMES,
        "run scripts/gen-formats.sh"
    );
}

/// After `SET dialect`, every statement runs as a query, without its
/// trailing semicolon.
#[test]
fn other_dialect() {
    if !live() {
        return;
    }
    let script = "SET allow_experimental_kusto_dialect = 1;\nSET dialect = 'kusto';\nprint x = 1 + 2;\nSET dialect = 'clickhouse';\nSELECT 4;";
    let (got, err, code) = shim(script);
    assert_eq!((got.as_str(), code), ("3\n4\n", 0), "{err}");
}

/// The invocation log must not hold the password, because CI keeps the log as
/// an artifact. Only the log is checked: the server can refuse the password.
#[test]
fn log_hides_the_password() {
    if !live() {
        return;
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let secret = format!("pw{}x{nanos}", std::process::id());
    let path = std::env::temp_dir().join(format!("shim-live-{}-{nanos}.log", std::process::id()));
    let forms = [
        (
            vec!["--password".to_owned(), secret.clone()],
            "--password ***",
        ),
        (vec![format!("--password={secret}")], "--password=***"),
    ];
    for (password, shown) in forms {
        let mut argv = vec!["--host".to_owned(), "localhost".to_owned()];
        argv.extend(password);
        argv.extend(["--query".to_owned(), "SELECT 1".to_owned()]);
        run_with_log(
            &argv,
            Some(path.to_str().unwrap().to_owned()),
            &mut std::io::empty(),
            &mut Vec::new(),
            &mut Vec::new(),
        );
        let log = std::fs::read_to_string(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(!log.contains(&secret), "{log}");
        assert!(
            log.contains(&format!("argv=--host localhost {shown} --query SELECT 1\n")),
            "{log}"
        );
        // The run got past the arguments, so the log also has the records of
        // the runner (the URL, the query, and an error when the server
        // refuses the password).
        assert!(log.contains("\nquery=SELECT 1\n"), "{log}");
    }
}

/// The session state that a `SET` changes as clickhouse-client reads it: a
/// query parameter for `USE`, `DEFAULT`, and the forms of a Bool value. The
/// values are the results of clickhouse-client 26.10 for the same input.
#[test]
fn set_values_of_the_session() {
    if !live() {
        return;
    }
    // A `SET param_...` replaces the command-line value, also for USE.
    let script = "SET param_d = 'system'; SELECT {d:String}; USE {d:Identifier}; \
                  SELECT currentDatabase();";
    let (got, err, code) = shim_args(&["--param_d=default"], script);
    assert_eq!((got.as_str(), code), ("system\nsystem\n", 0), "{err}");
    for value in ["'sys\\x74em'", "system", "`system`", "“system”"] {
        let script =
            format!("SET param_d = {value}; USE {{d:Identifier}}; SELECT currentDatabase();");
        let (got, err, code) = shim(&script);
        assert_eq!((got.as_str(), code), ("system\n", 0), "{value}: {err}");
    }

    // `SET dialect = DEFAULT` gives SQL again.
    for script in [
        "SET dialect = DEFAULT; SELECT 7 FORMAT TSVWithNames;",
        "SET dialect = 'kusto'; SET dialect = default; SELECT 7 FORMAT TSVWithNames;",
    ] {
        let (got, err, code) = shim(script);
        assert_eq!((got.as_str(), code), ("7\n7\n", 0), "{script}: {err}");
    }

    // A Bool value: a number that is 0 or 1 in any form.
    for value in ["00", "0x0", "0x0p0", "-0", "0.0", "'0'", "'FALSE'"] {
        let script = format!(
            "CREATE TEMPORARY TABLE x (v UInt8); SET throw_if_no_data_to_insert = {value}; \
             INSERT INTO x VALUES; SELECT count() FROM x;"
        );
        let (got, err, code) = shim(&script);
        assert_eq!((got.as_str(), code), ("0\n", 0), "{value}: {err}");
    }
    let (got, err, code) = shim("SET implicit_select = 0x1; 1 + 1");
    assert_eq!((got.as_str(), code), ("2\n", 0), "{err}");

    // DEFAULT is the default of the setting, not the command-line value.
    // (Contrast cases: the shim read the word `DEFAULT` as true before, and
    // that is the default of both settings.)
    let script = "CREATE TEMPORARY TABLE x (v UInt8); \
                  SET throw_if_no_data_to_insert = DEFAULT; INSERT INTO x VALUES; SELECT 1;";
    let (got, err, code) = shim_args(&["--throw_if_no_data_to_insert=0"], script);
    assert_eq!((got.as_str(), code), ("", 108), "{err}");
    let script = "SET implicit_select = 1; SELECT 5; SET implicit_select = DEFAULT; 1 + 1";
    let (got, err, code) = shim(script);
    assert_eq!((got.as_str(), code), ("5\n", 62), "{err}");

    // A heredoc value.
    let script = "SET param_d = $$system$$; USE {d:Identifier}; SELECT currentDatabase();";
    let (got, err, code) = shim(script);
    assert_eq!((got.as_str(), code), ("system\n", 0), "{err}");

    // A Bool setting with no value is true (the syntax of newer servers).
    if on_pinned_server() {
        let script = "CREATE TEMPORARY TABLE x (v UInt8); SET throw_if_no_data_to_insert = 0; \
                      SET throw_if_no_data_to_insert; INSERT INTO x VALUES; SELECT 1;";
        let (got, err, code) = shim(script);
        assert_eq!((got.as_str(), code), ("", 108), "{err}");
    }
}

/// An INSERT with inline data when stdin also has data (`--query`):
/// clickhouse-client refuses an asynchronous INSERT (`async_insert` is 1 by
/// default) with NOT_IMPLEMENTED, and inserts both data otherwise. The shim
/// does not send both: it stops with an error of its own there. The values
/// are the results of clickhouse-client 26.10 for the same input.
#[test]
fn inline_data_and_stdin() {
    if !live() {
        return;
    }
    let create = "CREATE TEMPORARY TABLE x (v UInt8);";
    let refused = |args: &[&str], script: &str, stdin: &[u8]| {
        let (got, err, code) = shim_stdin(&[args, &["--query", script]].concat(), stdin);
        assert_eq!((got.as_str(), code), ("", 48), "{script}: {err}");
        assert!(
            err.contains(
                "Processing async inserts with both inlined and external data (from stdin or \
                 infile) is not supported. (NOT_IMPLEMENTED)"
            ),
            "{script}: {err}"
        );
    };
    refused(
        &[],
        &format!("{create} INSERT INTO x VALUES (1); SELECT v FROM x"),
        b"(2)",
    );
    refused(
        &[],
        &format!("{create} INSERT INTO x FORMAT CSV\n1\n"),
        b"2\n",
    );
    refused(
        &["--async_insert=0"],
        &format!("{create} SET async_insert = DEFAULT; INSERT INTO x VALUES (1);"),
        b"(2)",
    );
    refused(
        &["--compatibility=24.1"],
        &format!(
            "{create} SET compatibility = DEFAULT; SET compatibility = '24.1'; \
             SET compatibility = ''; INSERT INTO x VALUES (1);"
        ),
        b"(2)",
    );

    // The data stays in stdin for the next INSERT with no data in its text.
    let script = format!(
        "{create} INSERT INTO x VALUES (1); -- {{ clientError NOT_IMPLEMENTED }}\n\
         INSERT INTO x VALUES (3); -- {{ clientError NOT_IMPLEMENTED }}\n\
         INSERT INTO x VALUES; SELECT v FROM x"
    );
    let (got, err, code) = shim_stdin(&["--query", &script], b"(2)");
    assert_eq!((got.as_str(), code), ("2\n", 0), "{err}");

    // No data in stdin, or an INSERT that takes no data: only the query runs.
    for (script, stdin) in [
        (
            format!("{create} INSERT INTO x VALUES (1); SELECT v FROM x"),
            &b""[..],
        ),
        (
            format!("{create} INSERT INTO x SELECT 1; SELECT v FROM x"),
            b"(2)",
        ),
    ] {
        let (got, err, code) = shim_stdin(&["--query", &script], stdin);
        assert_eq!((got.as_str(), code), ("1\n", 0), "{script}: {err}");
    }

    // A synchronous INSERT: clickhouse-client gives `1\n2\n`; the shim stops
    // and inserts nothing.
    for (args, set) in [
        (&["--async_insert=0"][..], ""),
        (&[][..], "SET async_insert = 00;"),
    ] {
        let script = format!("{create} {set} INSERT INTO x VALUES (1); SELECT v FROM x");
        let (got, err, code) = shim_stdin(&[args, &["--query", &script]].concat(), b"(2)");
        assert_eq!((got.as_str(), code), ("", 1), "{script}: {err}");
        assert!(err.contains("not supported with async_insert = 0"), "{err}");
    }
    // The SETTINGS of the INSERT or a compatibility setting can make it
    // synchronous (clickhouse-client: `1\n2\n`): the shim does not give the
    // error of clickhouse-client there, and stops.
    for (args, insert) in [
        (
            &[][..],
            "INSERT INTO x SETTINGS async_insert = 0 VALUES (1);",
        ),
        (
            &[][..],
            "INSERT INTO x (SELECT * FROM input('v UInt8') SETTINGS async_insert = 0) \
             FORMAT Values (1);",
        ),
        (
            &[][..],
            "SET compatibility = '24.1'; INSERT INTO x VALUES (1);",
        ),
        (&["--compatibility=24.1"][..], "INSERT INTO x VALUES (1);"),
    ] {
        let script = format!("{create} {insert} SELECT v FROM x");
        let (got, err, code) = shim_stdin(&[args, &["--query", &script]].concat(), b"(2)");
        assert_eq!((got.as_str(), code), ("", 1), "{script}: {err}");
        assert!(err.contains("clickhouse-test-runner: "), "{err}");
    }
}

/// A terminal as stdin: as clickhouse-client, an INSERT with inline data
/// does not look for data there.
#[test]
fn inline_data_and_a_terminal() {
    if !live() {
        return;
    }
    let argv: Vec<String> = [
        "--host",
        "localhost",
        "--query",
        "CREATE TEMPORARY TABLE x (v UInt8); INSERT INTO x VALUES (1); SELECT v FROM x",
    ]
    .iter()
    .map(|a| a.to_string())
    .collect();
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = crate::run_input(
        &argv,
        None,
        crate::Input {
            stdin: &mut &b"(2)"[..],
            terminal: true,
        },
        &mut out,
        &mut err,
    );
    assert_eq!(
        (String::from_utf8_lossy(&out).as_ref(), code),
        ("1\n", 0),
        "{}",
        String::from_utf8_lossy(&err)
    );
}

/// An INSERT with inline data waits only for the first bytes of stdin, not
/// for its end (clickhouse-client 26.10 fails at once for `(printf '(2)';
/// sleep 8) | clickhouse-client -q '... VALUES (1)'`).
#[test]
fn inline_data_and_endless_stdin() {
    if !live() {
        return;
    }
    // A reader that gives `(2)`, and fails the test when it is read again.
    struct Endless(bool);
    impl std::io::Read for Endless {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            assert!(!self.0, "stdin was read after its first bytes");
            self.0 = true;
            buf[..3].copy_from_slice(b"(2)");
            Ok(3)
        }
    }
    let argv: Vec<String> = [
        "--host",
        "localhost",
        "--query",
        "CREATE TEMPORARY TABLE x (v UInt8); INSERT INTO x VALUES (1);",
    ]
    .iter()
    .map(|a| a.to_string())
    .collect();
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run(&argv, &mut Endless(false), &mut out, &mut err);
    let err = String::from_utf8_lossy(&err);
    assert_eq!(code, 48, "{err}");
    assert!(err.contains("(NOT_IMPLEMENTED)"), "{err}");
}

/// A stdin that cannot be read is no data for an INSERT with inline data, as
/// in clickhouse-client (`clickhouse-client -q '... VALUES (1)' < /`).
#[test]
fn inline_data_and_unreadable_stdin() {
    if !live() {
        return;
    }
    struct Broken;
    impl std::io::Read for Broken {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("Is a directory"))
        }
    }
    let argv: Vec<String> = [
        "--host",
        "localhost",
        "--query",
        "CREATE TEMPORARY TABLE x (v UInt8); INSERT INTO x VALUES (1); SELECT v FROM x",
    ]
    .iter()
    .map(|a| a.to_string())
    .collect();
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run(&argv, &mut Broken, &mut out, &mut err);
    assert_eq!(
        (String::from_utf8_lossy(&out).as_ref(), code),
        ("1\n", 0),
        "{}",
        String::from_utf8_lossy(&err)
    );
}

/// A stdin that cannot be read is no data for an INSERT with no data in its
/// text either, as in clickhouse-client 26.10 (`< /`: NO_DATA_TO_INSERT, or
/// nothing with `throw_if_no_data_to_insert` 0).
#[test]
fn insert_without_data_and_unreadable_stdin() {
    if !live() {
        return;
    }
    struct Broken;
    impl std::io::Read for Broken {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("Is a directory"))
        }
    }
    let create = "CREATE TEMPORARY TABLE x (v UInt8);";
    for (args, script, want) in [
        (
            &[][..],
            format!("{create} INSERT INTO x VALUES; SELECT 1"),
            ("", 108),
        ),
        (
            &["--throw_if_no_data_to_insert=0"][..],
            format!("{create} INSERT INTO x VALUES; SELECT count() FROM x"),
            ("0\n", 0),
        ),
        (
            &[][..],
            format!("{create} INSERT INTO x VALUES (1); INSERT INTO x VALUES; SELECT 1"),
            ("", 108),
        ),
    ] {
        let mut argv: Vec<String> = ["--host", "localhost"]
            .iter()
            .chain(args)
            .map(|a| a.to_string())
            .collect();
        argv.extend(["--query".to_owned(), script.clone()]);
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = run(&argv, &mut Broken, &mut out, &mut err);
        assert_eq!(
            (String::from_utf8_lossy(&out).as_ref(), code),
            want,
            "{script}: {}",
            String::from_utf8_lossy(&err)
        );
    }
}

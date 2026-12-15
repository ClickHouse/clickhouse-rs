//! Runs the statements of one invocation through clickhouse-rs, on one
//! session.
//!
//! clickhouse-rs speaks HTTP. A session over HTTP is a `session_id`: the
//! client sends the same `session_id` setting with every request, so `SET`,
//! `USE` and temporary tables last for the whole invocation, also after an
//! error. The shim sends nothing that `clickhouse-client` does not send,
//! because some tests read their own queries from `system.query_log`.

use crate::args::{Options, bool_setting, http_port};
use crate::format::{OutputFormat, returns_rows, split_output_format};
use crate::log::InvocationLog;
use crate::render::{Context, render_cell, write_string};
use crate::split::{
    Statement, dollar_token_end, has_word, heredoc_end, is_insert, is_word_byte, leading_keyword,
    leading_word_is_call, skip_block_comment, skip_line_comment, skip_quoted, skip_unicode_quoted,
    skip_whitespace_and_comments, starts_line_comment, starts_unicode_quote, starts_with_paren,
    unicode_unquoted, unquote_identifier, word_end,
};
use crate::value::decode_column;
use clickhouse::Client;
use clickhouse::error::Error as ClientError;
use std::collections::BTreeMap;
use std::hash::{BuildHasher, Hasher};
use std::io::{Read, Write};

const NOT_IMPLEMENTED: i32 = 48;
const SYNTAX_ERROR: i32 = 62;
const NO_DATA_TO_INSERT: i32 = 108;

/// Why a statement or the invocation failed.
#[derive(Debug)]
pub(crate) enum Failure {
    /// A server exception (`Code: N. DB::Exception: ...`).
    Server { code: i32, message: String },
    /// An error that clickhouse-client finds itself, with its error code.
    Client { code: i32, message: String },
    /// A result that does not match the test hint.
    Hint { message: String, code: Option<i32> },
    /// Any other error: of the client, of the shim, or of the output.
    Other(String),
}

impl From<ClientError> for Failure {
    fn from(e: ClientError) -> Self {
        match &e {
            ClientError::BadResponse(message) => match server_error_code(message) {
                Some(code) => Failure::Server {
                    code,
                    message: message.clone(),
                },
                None => Failure::Other(e.to_string()),
            },
            _ => Failure::Other(format!("clickhouse-rs: {}", error_chain(&e))),
        }
    }
}

/// The text of an error and of its sources, without the repetitions (an
/// error often writes its source into its own text).
pub(crate) fn error_chain(e: &dyn std::error::Error) -> String {
    let mut text = e.to_string();
    let mut source = e.source();
    while let Some(s) = source {
        let s_text = s.to_string();
        if !text.contains(&s_text) {
            text.push_str(": ");
            text.push_str(&s_text);
        }
        source = s.source();
    }
    text
}

impl From<std::io::Error> for Failure {
    fn from(e: std::io::Error) -> Self {
        Failure::Other(format!("write stdout: {e}"))
    }
}

/// Reads the error code of a server exception. The client gives the text
/// of the exception (`Code: 60. DB::Exception: ...`), or only `Code: 60`
/// from the `X-ClickHouse-Exception-Code` header when the body is empty.
/// An exception that is not a `DB::Exception` has a prefix before the code
/// (`Poco::Exception. Code: 1000, e.code() = 0, ...`; the forms of
/// `getCurrentExceptionMessage` in ClickHouse's `src/Common/Exception.cpp`).
pub(crate) fn server_error_code(message: &str) -> Option<i32> {
    const PREFIXES: [&str; 3] = [
        "Poco::Exception. ",
        "std::exception. ",
        "Unknown exception. ",
    ];
    let message = message.trim_start();
    let message = PREFIXES
        .iter()
        .find_map(|p| message.strip_prefix(p))
        .unwrap_or(message);
    let rest = message.strip_prefix("Code: ")?;
    let end = rest
        .bytes()
        .position(|c| !c.is_ascii_digit())
        .unwrap_or(rest.len());
    rest[..end].parse().ok()
}

/// Tells if a `SYNTAX_ERROR` comes from a function that parses its argument
/// (`formatQuery`, `formatQuerySingleLine`), not from the statement itself.
/// The statement then parsed, and the server adds the context of the
/// function to the message: `In scope ...` (analyzer) or `While processing
/// ...` (old analyzer). A statement that does not parse has no such context.
fn is_syntax_error_of_function(message: &str) -> bool {
    message.contains(": In scope ") || message.contains(": While processing ")
}

pub(crate) struct Runner<'a> {
    client: Client,
    log: &'a mut InvocationLog,
    ctx: Context,
    /// The command-line settings that go with each query, as
    /// clickhouse-client sends them. A `SET` of the same setting in the test
    /// removes it from here, because the session then holds the value.
    settings: BTreeMap<String, String>,
    /// The command-line query parameters (`--param_<name>`) that go with each
    /// query. A `SET param_<name>` removes the parameter from here, because the
    /// session then holds the value.
    params: BTreeMap<String, String>,
    /// The query parameters of the `SET param_<name>` statements. As in
    /// clickhouse-client, they replace the command-line values, also for
    /// `USE {name:Identifier}`.
    set_params: BTreeMap<String, String>,
    /// The value of the last `SET dialect` (empty: the default, SQL).
    dialect: String,
    /// Set by `SET implicit_select = 1`, with which an expression alone
    /// (`1 + 2`) is a query.
    implicit: bool,
    /// `ignore_format_null_for_explain` (on by default), from a `SET`: with
    /// it, the server ignores `FORMAT Null` for EXPLAIN and sends the plan.
    explain_ignores_null: bool,
    /// `throw_if_no_data_to_insert`, from the command line or a `SET`.
    throw_if_no_data: bool,
    /// `async_insert`, from the command line or a `SET`. clickhouse-client
    /// reads it to refuse an INSERT with inline data and data in stdin.
    async_insert: bool,
    /// A `compatibility` from the command line or a `SET`: it can change the
    /// default of `async_insert`.
    compatibility: bool,
    /// stdin is a terminal: clickhouse-client does not look for data there
    /// for an INSERT with inline data.
    stdin_terminal: bool,
    /// The start of stdin that was read and not sent yet.
    stdin_head: Vec<u8>,
    /// All of stdin was read.
    stdin_end: bool,
}

impl<'a> Runner<'a> {
    pub(crate) fn new(opts: &Options, log: &'a mut InvocationLog, stdin_terminal: bool) -> Self {
        let session_id = new_session_id();
        log.add("session_id", &session_id);
        // `main` stops before this with `--secure` (no TLS feature), so the
        // scheme is always `http`; the secure branch keeps the port mapping
        // of `http_port` for a build with TLS.
        let scheme = if opts.secure { "https" } else { "http" };
        let port = http_port(opts.port, opts.secure, |name| std::env::var(name).ok());
        let host = if opts.host.contains(':') {
            format!("[{}]", opts.host)
        } else {
            opts.host.clone()
        };
        let url = format!("{scheme}://{host}:{port}");
        log.add("url", &url);
        let client = Client::default()
            .with_url(url)
            .with_user(opts.user.clone())
            .with_password(opts.password.clone())
            .with_database(opts.database.clone())
            .with_setting("session_id", session_id);
        Runner {
            client,
            log,
            ctx: Context::default(),
            settings: opts.settings.clone(),
            params: opts.params.clone(),
            set_params: BTreeMap::new(),
            dialect: String::new(),
            implicit: false,
            explain_ignores_null: true,
            throw_if_no_data: opts.throw_if_no_data_to_insert,
            async_insert: opts.async_insert,
            compatibility: opts.compatibility,
            stdin_terminal,
            stdin_head: Vec::new(),
            stdin_end: false,
        }
    }

    /// Runs the statements in order. It stops at the first statement whose
    /// result does not match its test hint, as `clickhouse-client` does. An
    /// INSERT with no data in its text reads the data from `data` (stdin, or
    /// nothing when the statements came from stdin).
    pub(crate) async fn run(
        &mut self,
        stmts: &[Statement],
        out: &mut dyn Write,
        data: &mut dyn Read,
    ) -> Result<(), Failure> {
        for st in stmts {
            self.run_one(st, out, data).await?;
        }
        Ok(())
    }

    async fn run_one(
        &mut self,
        st: &Statement,
        out: &mut dyn Write,
        data: &mut dyn Read,
    ) -> Result<(), Failure> {
        if let Some(err) = &st.hint.parse_error {
            self.echo(st, out)?;
            return Err(Failure::Other(err.clone()));
        }
        self.log.add("query", &st.sql);
        let mut output = StatementOutput {
            out,
            echo: st.hint.echo_this.then_some(st.full.as_str()),
        };
        let result = if st.needs_data {
            self.insert_data(&st.sql, data).await
        } else if st.inline_data && self.stdin_has_data(data)? {
            Err(self.inline_and_stdin_data(&st.sql))
        } else {
            self.execute(&st.sql, &mut output).await
        };
        // clickhouse-client parses a statement before it echoes it, so it does
        // not echo a statement with a syntax error. The server sends a syntax
        // error before any rows.
        let unparsable = matches!(
            &result,
            Err(Failure::Server {
                code: SYNTAX_ERROR,
                message,
            }) if !is_syntax_error_of_function(message)
        );
        if !unparsable {
            output.write_echo()?;
        }
        output.out.flush()?;

        let from_client = matches!(&result, Err(Failure::Client { .. }));
        match result {
            Ok(()) if st.hint.expects_error() => Err(Failure::Hint {
                message: format!(
                    "expected {}, but the query succeeded (query: {})",
                    st.hint.label(),
                    st.full
                ),
                code: None,
            }),
            Ok(()) => self.after_success(&st.sql),
            Err(Failure::Server { code, message } | Failure::Client { code, message })
                if st.hint.expects_error() =>
            {
                // A server error can satisfy a `clientError` hint (the server
                // finds the syntax errors that clickhouse-client finds
                // locally), and a syntax error of the server can satisfy a
                // `serverError` hint: the program cannot tell a syntax error
                // of the statement from one that only the server finds (of a
                // function argument, `RESPECT NULLS`, ...). An error that the
                // program finds itself satisfies only a `clientError` hint.
                let matched = if from_client {
                    st.hint.matches_client_error(code)
                } else {
                    st.hint.matches(code)
                };
                if matched {
                    self.log.add("expected_error_matched", &st.hint.label());
                    Ok(())
                } else {
                    Err(Failure::Hint {
                        message: format!(
                            "expected {}, but got {message} (query: {})",
                            st.hint.label(),
                            st.full
                        ),
                        code: Some(code),
                    })
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Writes the statement for the `echo` test hints.
    fn echo(&self, st: &Statement, out: &mut dyn Write) -> std::io::Result<()> {
        if st.hint.echo_this {
            out.write_all(st.full.as_bytes())?;
            out.write_all(b"\n")?;
        }
        Ok(())
    }

    fn query(&self, sql: &str) -> clickhouse::query::Query {
        // `query_raw`: the test SQL has `?` in literals and in the ternary
        // operator, which `Client::query` reads as bind placeholders.
        let mut q = self.client.query_raw(sql);
        for (name, value) in self.query_settings() {
            q = q.with_setting(name, value);
        }
        q
    }

    /// The settings that go with each statement: the command-line settings
    /// and the query parameters.
    fn query_settings(&self) -> impl Iterator<Item = (String, String)> + '_ {
        let settings = self.settings.iter().map(|(n, v)| (n.clone(), v.clone()));
        // The raw value of a parameter, as clickhouse-client sends it.
        // `Query::param` would escape a string value.
        let params = self
            .params
            .iter()
            .map(|(n, v)| (format!("param_{n}"), v.clone()));
        settings.chain(params)
    }

    /// Runs an INSERT that has no data in its text, as clickhouse-client
    /// (`ClientBase::processInsertQuery`): the data is all of `data`, and
    /// with no data the INSERT fails with NO_DATA_TO_INSERT, or does nothing
    /// when `throw_if_no_data_to_insert` is 0. The data goes with
    /// `Client::insert_formatted_with()`; the server reads the query from the
    /// URL and the data from the request body.
    async fn insert_data(&mut self, sql: &str, data: &mut dyn Read) -> Result<(), Failure> {
        let mut bytes = std::mem::take(&mut self.stdin_head);
        if !self.stdin_end {
            self.stdin_end = true;
            if let Err(e) = data.read_to_end(&mut bytes) {
                // clickhouse-client takes a stdin that it cannot read (a
                // directory) as no data (`isStdinNotEmptyAndValid`); an
                // error after some data fails the INSERT.
                if !bytes.is_empty() {
                    return Err(Failure::Other(format!("read stdin: {e}")));
                }
                self.log.add("stdin_error", &e.to_string());
            }
        }
        self.log.add("stdin_data_bytes", &bytes.len().to_string());
        if bytes.is_empty() {
            if !self.throw_if_no_data {
                return Ok(());
            }
            return Err(Failure::Client {
                code: NO_DATA_TO_INSERT,
                message: "Code: 108. DB::Exception: No data to insert. (NO_DATA_TO_INSERT)"
                    .to_owned(),
            });
        }
        let sql = sql.trim_end_matches([' ', '\t', '\x0c', '\r', '\n']);
        let sql = sql.strip_suffix(';').unwrap_or(sql);
        let mut insert = self.client.insert_formatted_with(sql);
        for (name, value) in self.query_settings() {
            insert = insert.with_setting(name, value);
        }
        insert.send(bytes.into()).await?;
        insert.end().await?;
        Ok(())
    }

    /// Tells whether stdin has data for an INSERT with inline data. As
    /// clickhouse-client (`isStdinNotEmptyAndValid`), it does not look at a
    /// terminal, and it waits only for the first bytes, not for the end of
    /// stdin. The data stays for the next INSERT that has no data in its
    /// text.
    fn stdin_has_data(&mut self, data: &mut dyn Read) -> Result<bool, Failure> {
        if self.stdin_terminal || self.stdin_end {
            return Ok(!self.stdin_head.is_empty());
        }
        if !self.stdin_head.is_empty() {
            return Ok(true);
        }
        let mut buf = vec![0; 64 * 1024];
        let n = loop {
            match data.read(&mut buf) {
                Ok(n) => break n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                // clickhouse-client takes a stdin that it cannot read (a
                // directory) as no data.
                Err(e) => {
                    self.log.add("stdin_error", &e.to_string());
                    break 0;
                }
            }
        };
        buf.truncate(n);
        self.stdin_end = n == 0;
        self.stdin_head = buf;
        Ok(n > 0)
    }

    /// The failure of an INSERT with inline data when stdin also has data.
    /// clickhouse-client refuses an asynchronous INSERT
    /// (`ClientBase::processParsedSingleQuery`; `async_insert` is 1 by
    /// default), and sends both data otherwise (or refuses them too in its
    /// inline-insert mode). The shim does not send both
    /// (one HTTP body of the two needs a separator that depends on the
    /// format), so it stops with an error of its own there. It also stops
    /// when it cannot tell whether the INSERT is asynchronous: the `SETTINGS`
    /// of the statement (also of a query in parentheses; the check is broader
    /// than the clause: a word `SETTINGS` in the data or a column named
    /// `settings` counts too) and `compatibility` can change `async_insert`.
    fn inline_and_stdin_data(&self, sql: &str) -> Failure {
        if !self.async_insert {
            return Failure::Other(
                "clickhouse-test-runner: an INSERT with inline data and data in stdin is not \
                 supported with async_insert = 0 (clickhouse-client inserts both)"
                    .to_owned(),
            );
        }
        if self.compatibility || has_word(sql, "SETTINGS") {
            return Failure::Other(
                "clickhouse-test-runner: an INSERT with inline data and data in stdin is not \
                 supported with SETTINGS in the INSERT or a compatibility setting \
                 (clickhouse-client inserts both when they make async_insert 0)"
                    .to_owned(),
            );
        }
        Failure::Client {
            code: NOT_IMPLEMENTED,
            message: "Code: 48. DB::Exception: Processing async inserts with both inlined and \
                      external data (from stdin or infile) is not supported. (NOT_IMPLEMENTED)"
                .to_owned(),
        }
    }

    /// Runs one statement and writes its result to `out`, block by block.
    async fn execute(&mut self, sql: &str, out: &mut StatementOutput<'_>) -> Result<(), Failure> {
        let other_dialect = self.other_dialect(sql);
        let sql = if other_dialect {
            // Over HTTP the server parses the request body as one query, and
            // the parsers of other dialects do not accept a trailing
            // semicolon.
            let s = sql.trim_end_matches([' ', '\t', '\r', '\n']);
            s.strip_suffix(';').unwrap_or(s)
        } else {
            sql
        };
        let implicit_select = !returns_rows(sql) && self.implicit_select(sql);
        if !returns_rows(sql) && !other_dialect && !implicit_select {
            self.query(sql).execute().await?;
            return Ok(());
        }
        let (query, mut format) = if other_dialect || implicit_select {
            // The FORMAT clause is SQL; other dialects can use the word
            // differently (the `format` pipe of LogsQL). An expression alone
            // (`SET implicit_select = 1`) has no FORMAT clause: the parser
            // reads `1 + 2 FORMAT TSV` as an alias `FORMAT` and refuses
            // `TSV` (SYNTAX_ERROR), in clickhouse-client and in the server.
            (sql.to_owned(), OutputFormat::tab_separated())
        } else {
            split_output_format(sql)
        };
        if !format.supported {
            return Err(Failure::Other(format!(
                "clickhouse-test-runner: output format {} is not supported: the shim reads results \
                 as Native with clickhouse-rs and writes only the TabSeparated formats and Null",
                format.name
            )));
        }
        // A statement in parentheses, `(EXPLAIN ...) FORMAT Null`, is a
        // SELECT for the server: it does not ignore the clause there.
        let explain_null = format.discard
            && self.explain_ignores_null
            && leading_keyword(sql) == "EXPLAIN"
            && !starts_with_paren(sql);
        if explain_null {
            // With ignore_format_null_for_explain, the server ignores
            // `FORMAT Null` for EXPLAIN and sends the plan in the default
            // format (Native). Write the rows that it sends.
            format = OutputFormat::tab_separated();
        } else if format.discard {
            // `FORMAT Null`: send the text as it is (a test can read it back
            // from system.query_log). The server sends nothing, in the `Null`
            // format, which `fetch_native()` refuses. `fetch_bytes("Native")`
            // sends the same `default_format` as `fetch_native()`: the
            // setting is part of the key of the query result cache.
            let mut cursor = self.query(sql).fetch_bytes("Native")?;
            let mut sent = false;
            while let Some(chunk) = cursor.next().await? {
                sent |= !chunk.is_empty();
            }
            if sent {
                // The server sent an EXPLAIN result that the program did not
                // expect, as Native bytes, which only `fetch_native()`
                // decodes: ignore_format_null_for_explain in a SETTINGS
                // clause, or EXPLAIN AST, whose FORMAT clause belongs to the
                // explained query.
                return Err(Failure::Other(
                    "clickhouse-test-runner: the server sent a result for a FORMAT Null query \
                     (ignore_format_null_for_explain in a SETTINGS clause, or EXPLAIN AST, whose \
                     FORMAT belongs to the explained query); the program follows \
                     ignore_format_null_for_explain only from a SET"
                        .to_owned(),
                ));
            }
            return Ok(());
        }
        // Remove the clause, so that the server sends Native. For EXPLAIN,
        // send `FORMAT Null` as it is.
        let query = if explain_null { sql.to_owned() } else { query };
        let mut cursor = self.query(&query).fetch_native()?;
        let mut header = format.names || format.types;
        // As clickhouse-client, write each block when it arrives: when the
        // server sends an exception after some blocks, the rows of those
        // blocks are in the output before the error.
        while let Some(block) = cursor.next().await? {
            let mut text = Vec::new();
            let columns = block.columns();
            if header {
                header = false;
                if format.names {
                    write_header(
                        &mut text,
                        columns.iter().map(|c| c.name_bytes().to_vec()),
                        format.raw,
                    );
                }
                if format.types {
                    write_header(
                        &mut text,
                        columns
                            .iter()
                            .map(|c| c.data_type().to_string().into_bytes()),
                        format.raw,
                    );
                }
            }
            let mut values = Vec::with_capacity(columns.len());
            for c in columns {
                let column = decode_column(c).map_err(|e| {
                    Failure::Other(format!(
                        "clickhouse-rs: decode column {:?} of type {}: {}",
                        String::from_utf8_lossy(c.name_bytes()),
                        c.data_type(),
                        error_chain(&e)
                    ))
                })?;
                if column.len() != block.num_rows() {
                    return Err(Failure::Other(format!(
                        "clickhouse-rs: column {:?} has {} values in a block of {} rows",
                        String::from_utf8_lossy(c.name_bytes()),
                        column.len(),
                        block.num_rows()
                    )));
                }
                values.push(column);
            }
            for row in 0..block.num_rows() {
                for (i, (c, column)) in columns.iter().zip(&values).enumerate() {
                    if i > 0 {
                        text.push(b'\t');
                    }
                    render_cell(
                        &mut text,
                        c.data_type(),
                        &column[row],
                        format.raw,
                        &self.ctx,
                    )
                    .map_err(|e| {
                        Failure::Other(format!(
                            "column {:?}: {e}",
                            String::from_utf8_lossy(c.name_bytes())
                        ))
                    })?;
                }
                text.push(b'\n');
            }
            out.write_block(&text)?;
        }
        Ok(())
    }

    /// Tells if the session uses another query language than SQL
    /// (`SET dialect = 'kusto'`, 'prql', ...). The shim cannot see if a
    /// statement in such a language returns rows, so it reads a result for
    /// each statement.
    fn other_dialect(&self, sql: &str) -> bool {
        !self.dialect.is_empty()
            && !self.dialect.eq_ignore_ascii_case("clickhouse")
            && leading_keyword(sql) != "SET"
    }

    /// Tells if the statement is an expression alone, which
    /// `SET implicit_select = 1` makes a query.
    fn implicit_select(&self, sql: &str) -> bool {
        self.implicit && !is_command(sql)
    }

    /// Updates the session state after a `USE` or `SET` statement.
    fn after_success(&mut self, sql: &str) -> Result<(), Failure> {
        match leading_keyword(sql).as_str() {
            "USE" => {
                let mut params = self.params.clone();
                params.extend(self.set_params.clone());
                let db = parse_use_database(sql, &params).ok_or_else(|| {
                    Failure::Other(format!(
                        "clickhouse-test-runner: cannot read the database name of {sql:?}"
                    ))
                })?;
                // The client sends its database with each request, and that
                // database replaces the current database of the session.
                self.log.add("database", &db);
                self.client = self.client.clone().with_database(db);
            }
            "SET" => {
                for (name, value) in parse_set_assignments(sql) {
                    self.settings.remove(&name);
                    if let Some(param) = name.strip_prefix("param_") {
                        self.params.remove(param);
                        self.set_params.insert(param.to_owned(), value);
                        continue;
                    }
                    // `DEFAULT` gives the default value of the setting
                    // (`resetSettingsToDefaultValue`), not the command-line
                    // value.
                    let default = value.eq_ignore_ascii_case("DEFAULT");
                    match name.as_str() {
                        "dialect" => self.dialect = if default { String::new() } else { value },
                        "implicit_select" => self.implicit = !default && set_bool(&value),
                        "ignore_format_null_for_explain" => {
                            self.explain_ignores_null = default || set_bool(&value)
                        }
                        "throw_if_no_data_to_insert" => {
                            self.throw_if_no_data = default || set_bool(&value)
                        }
                        "async_insert" => self.async_insert = default || set_bool(&value),
                        "compatibility" => self.compatibility = !default && !value.is_empty(),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// Where the result of one statement goes. The echo of the statement (the
/// `echo` test hints) comes before the first block of its result.
struct StatementOutput<'o> {
    out: &'o mut dyn Write,
    /// The echo that is not written yet.
    echo: Option<&'o str>,
}

impl StatementOutput<'_> {
    fn write_echo(&mut self) -> std::io::Result<()> {
        if let Some(text) = self.echo.take() {
            self.out.write_all(text.as_bytes())?;
            self.out.write_all(b"\n")?;
        }
        Ok(())
    }

    fn write_block(&mut self, text: &[u8]) -> std::io::Result<()> {
        if text.is_empty() {
            return Ok(());
        }
        self.write_echo()?;
        self.out.write_all(text)
    }
}

/// Writes a header line (names or types). A Raw format writes it without
/// escapes, as its rows (`TabSeparatedRowOutputFormat::writeLine` in
/// ClickHouse).
fn write_header(out: &mut Vec<u8>, cells: impl Iterator<Item = Vec<u8>>, raw: bool) {
    for (i, cell) in cells.enumerate() {
        if i > 0 {
            out.push(b'\t');
        }
        if raw {
            out.extend_from_slice(&cell);
        } else {
            write_string(out, &cell, false);
        }
    }
    out.push(b'\n');
}

/// Tells if the statement starts with the keyword of a DDL, DML or other
/// command, which `SET implicit_select = 1` does not make a query. A first
/// word that a `(` follows is a function call (`replace('a', 'a', 'b')`), not
/// a keyword.
fn is_command(sql: &str) -> bool {
    if leading_word_is_call(sql) {
        return false;
    }
    // `WITH 1 AS x INSERT INTO t ...` is an INSERT.
    is_insert(sql)
        || matches!(
            leading_keyword(sql).as_str(),
            "INSERT"
                | "DELETE"
                | "UPDATE"
                | "REPLACE"
                | "CREATE"
                | "DROP"
                | "ALTER"
                | "SET"
                | "USE"
                | "TRUNCATE"
                | "RENAME"
                | "OPTIMIZE"
                | "SYSTEM"
                | "GRANT"
                | "REVOKE"
                | "ATTACH"
                | "DETACH"
                | "KILL"
                | "EXCHANGE"
                | "UNDROP"
                | "BACKUP"
                | "RESTORE"
        )
}

/// Reads the value of a Bool setting in a `SET` that the server accepted (a
/// value of `parse_set_assignments`). The server takes a number as a Bool
/// when it is 0 or 1 in any form (`00`, `0x0`, `-0`, `0.0`, `1_0` is 10 and
/// refused), and a string or a literal `true` or `false` in any case.
fn set_bool(value: &str) -> bool {
    let digits = value.trim_start_matches(['+', '-']);
    if !digits.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
        return bool_setting(value);
    }
    let lower = digits.to_ascii_lowercase();
    let mantissa = if let Some(hex) = lower.strip_prefix("0x") {
        // A hexadecimal float has its exponent after `p` (`0x1p-3`).
        hex.split('p').next().unwrap_or_default()
    } else if let Some(bin) = lower.strip_prefix("0b") {
        bin
    } else {
        lower.split('e').next().unwrap_or_default()
    };
    mantissa
        .bytes()
        .any(|c| c.is_ascii_alphanumeric() && c != b'0')
}

fn new_session_id() -> String {
    // Two hashers with random keys: 128 random bits without a dependency.
    let mut id = String::from("clickhouse-rs-test-runner-");
    for _ in 0..2 {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u128(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or_default(),
        );
        h.write_u32(std::process::id());
        id.push_str(&format!("{:016x}", h.finish()));
    }
    id
}

/// Returns the database name of a `USE [DATABASE] <name>` statement. A
/// `{name:Identifier}` query parameter is replaced by its value. Comments can
/// come between the tokens, as for the ClickHouse lexer.
pub(crate) fn parse_use_database(sql: &str, params: &BTreeMap<String, String>) -> Option<String> {
    let text = without_comments(sql);
    let b = text.as_bytes();
    let mut i = skip_whitespace_and_comments(b, 0) + "USE".len();
    i = skip_whitespace_and_comments(b, i);
    let keyword_end = word_end(b, i);
    if text[i..keyword_end].eq_ignore_ascii_case("DATABASE") {
        // `USE database` uses the database named `database`.
        let next = skip_whitespace_and_comments(b, keyword_end);
        if next < b.len() && b[next] != b';' {
            i = next;
        }
    }
    let (name, end) = match b.get(i)? {
        b'`' | b'"' => {
            let end = skip_quoted(b, i);
            (unquote_identifier(&text[i..end])?, end)
        }
        b'{' => {
            let end = i + text[i..].find('}')? + 1;
            let (name, _) = text[i + 1..end - 1].split_once(':')?;
            (params.get(name.trim())?.clone(), end)
        }
        _ if starts_unicode_quote(b, i) => {
            let end = skip_unicode_quoted(b, i);
            (unicode_unquoted(&text[i..end], true)?.to_owned(), end)
        }
        _ => {
            let end = word_end(b, i);
            if end == i {
                return None;
            }
            (text[i..end].to_owned(), end)
        }
    };
    let mut rest = skip_whitespace_and_comments(b, end);
    if rest < b.len() && b[rest] == b';' {
        rest = skip_whitespace_and_comments(b, rest + 1);
    }
    (rest == b.len()).then_some(name)
}

/// Returns the text with each comment outside the quotes replaced by a space.
fn without_comments(sql: &str) -> String {
    let b = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let (mut i, mut copied) = (0, 0);
    while i < b.len() {
        let c = b[i];
        let end = if c == b'\'' || c == b'"' || c == b'`' {
            i = skip_quoted(b, i);
            continue;
        } else if starts_unicode_quote(b, i) {
            i = skip_unicode_quoted(b, i);
            continue;
        } else if is_word_byte(c) {
            // A word, also with `$` in it: `a$x$` does not start a heredoc.
            i = word_end(b, i);
            continue;
        } else if c == b'$' {
            i = dollar_token_end(b, i);
            continue;
        } else if starts_line_comment(&b[i..]) {
            skip_line_comment(b, i)
        } else if b[i..].starts_with(b"/*") {
            skip_block_comment(b, i)
        } else {
            i += 1;
            continue;
        };
        out.push_str(&sql[copied..i]);
        out.push(' ');
        i = end;
        copied = end;
    }
    out.push_str(&sql[copied..]);
    out
}

/// Returns the settings that a `SET a = 1, b = 'x'` statement assigns, with
/// their values as the parser reads them: a string without its quotes and
/// escapes, a quoted name without its quotes, other values as they are. A
/// setting with no value is `1` (`SET async_insert`: a Bool setting is true).
/// Comments can come between the tokens, and a name can be quoted (`` SET
/// `max_threads` = 1 ``). A statement that is not a list of assignments
/// (`SET ROLE r1, r2`) gives no setting.
pub(crate) fn parse_set_assignments(sql: &str) -> BTreeMap<String, String> {
    let sql = without_comments(sql);
    let i = skip_whitespace_and_comments(sql.as_bytes(), 0) + "SET".len();
    let body = sql.get(i..).unwrap_or("").trim();
    let body = body.strip_suffix(';').unwrap_or(body);
    let mut out = BTreeMap::new();
    let mut assignments = true;
    let mut add = |part: &str| {
        let (name, value) = match part.split_once('=') {
            Some((name, value)) => (name.trim(), Some(value.trim())),
            None => (part.trim(), None),
        };
        let quoted = matches!(name.as_bytes().first(), Some(b'`' | b'"'));
        if value.is_none() && !quoted && unicode_unquoted(name, true).is_none() {
            // A setting with no value is one name.
            let b = name.as_bytes();
            if name.is_empty() || word_end(b, 0) != b.len() {
                assignments = false;
                return;
            }
        }
        let Some(name) = (match quoted {
            true => unquote_identifier(name),
            false => Some(unicode_unquoted(name, true).unwrap_or(name).to_owned()),
        }) else {
            return;
        };
        let value = match value {
            None => "1".to_owned(),
            Some(v) => match v.as_bytes().first() {
                Some(b'\'' | b'`' | b'"') => unquote_identifier(v).unwrap_or_else(|| v.to_owned()),
                // A heredoc is a string with no escapes: `$tag$text$tag$`.
                Some(b'$') if heredoc_end(v.as_bytes(), 0) == Some(v.len()) => {
                    let tag = v[1..].find('$').map_or(0, |k| k + 2);
                    v[tag..v.len() - tag].to_owned()
                }
                _ => unicode_unquoted(v, false)
                    .or_else(|| unicode_unquoted(v, true))
                    .unwrap_or(v)
                    .to_owned(),
            },
        };
        out.insert(name, value);
    };
    let b = body.as_bytes();
    let (mut depth, mut start, mut j) = (0i32, 0, 0);
    while j < b.len() {
        match b[j] {
            b'\'' | b'"' | b'`' => {
                j = skip_quoted(b, j);
                continue;
            }
            _ if starts_unicode_quote(b, j) => {
                j = skip_unicode_quoted(b, j);
                continue;
            }
            // A word, also with `$` in it, and a heredoc (`$$a, b$$`).
            c if is_word_byte(c) => {
                j = word_end(b, j);
                continue;
            }
            b'$' => {
                j = dollar_token_end(b, j);
                continue;
            }
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth -= 1,
            b',' if depth == 0 => {
                add(&body[start..j]);
                start = j + 1;
            }
            _ => {}
        }
        j += 1;
    }
    add(&body[start..]);
    if !assignments {
        out.clear();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn use_database() {
        let params = BTreeMap::from([("CLICKHOUSE_DATABASE".to_owned(), "test_x".to_owned())]);
        for (input, want) in [
            ("USE db1;", "db1"),
            ("use `my db`", "my db"),
            ("-- c\nUSE DATABASE db2", "db2"),
            ("USE {CLICKHOUSE_DATABASE:Identifier};", "test_x"),
            ("USE \"db3\"", "db3"),
            ("USE /* switch */ system;", "system"),
            ("USE -- c\n  db4 /* c */ ; -- c", "db4"),
            ("USE DATABASE /* c */ `d b`", "d b"),
            ("USE database", "database"),
            ("USE {CLICKHOUSE_DATABASE:Identifier} -- c", "test_x"),
            // The escapes of a quoted name, and `$` in a word.
            ("USE `sys\\x74em`", "system"),
            ("USE \"sys\\x74em\";", "system"),
            ("USE `a\\db`", "a\\db"),
            ("USE a$b", "a$b"),
        ] {
            assert_eq!(
                parse_use_database(input, &params).as_deref(),
                Some(want),
                "{input}"
            );
        }
        // A name in Unicode quotes, and a `;` in Unicode quotes in the comment
        // text.
        assert_eq!(
            parse_use_database("USE “system”; -- ‘;’", &params).as_deref(),
            Some("system")
        );
        assert_eq!(parse_use_database("USE db1, db2", &params), None);
        assert_eq!(parse_use_database("USE db1 db2", &params), None);
        assert_eq!(
            parse_use_database("USE /* only a comment */", &params),
            None
        );
    }

    #[test]
    fn syntax_error_of_function() {
        // Messages of server 26.10 (test 04700_backup_settings_default_round_trip).
        assert!(is_syntax_error_of_function(
            "Code: 62. DB::Exception: Syntax error: failed at position 87 (end of query): . \
             Expected one of: token, Comma, end of query: In scope SELECT \
             formatQuerySingleLine('BACKUP TABLE t'). (SYNTAX_ERROR)"
        ));
        assert!(!is_syntax_error_of_function(
            "Code: 62. DB::Exception: Syntax error: failed at position 11 (end of query): . \
             Expected one of: token, DoubleColon, OR, AND. (SYNTAX_ERROR)"
        ));
    }

    #[test]
    fn set_assignments() {
        assert_eq!(
            parse_set_assignments("SET dialect = 'kusto', max_threads=1, x = (1, 2);"),
            BTreeMap::from([
                ("dialect".to_owned(), "kusto".to_owned()),
                ("max_threads".to_owned(), "1".to_owned()),
                ("x".to_owned(), "(1, 2)".to_owned()),
            ])
        );
        // Comments between the tokens and quoted names: the key is the name of
        // the setting.
        assert_eq!(
            parse_set_assignments(
                "SET /* q */ max_threads=3, `max_block_size` = 10 -- c\n, \"dialect\" = /* d */ 'kusto', /* a, b = c */ y = 'p--q';"
            ),
            BTreeMap::from([
                ("dialect".to_owned(), "kusto".to_owned()),
                ("max_block_size".to_owned(), "10".to_owned()),
                ("max_threads".to_owned(), "3".to_owned()),
                ("y".to_owned(), "p--q".to_owned()),
            ])
        );
        // Text in Unicode quotes: a comma and a comment start in it are text.
        assert_eq!(
            parse_set_assignments(
                "SET dialect = ‘clickhouse’, “max_threads” = 2, a = ‘x, /* y’, b = 3;"
            ),
            BTreeMap::from([
                ("a".to_owned(), "x, /* y".to_owned()),
                ("b".to_owned(), "3".to_owned()),
                ("dialect".to_owned(), "clickhouse".to_owned()),
                ("max_threads".to_owned(), "2".to_owned()),
            ])
        );
    }

    /// Values as the parser reads them (checked with clickhouse-client
    /// 26.10: `SET param_d = <value>; USE {d:Identifier}` uses `system`).
    #[test]
    fn set_values_as_the_parser_reads_them() {
        assert_eq!(
            parse_set_assignments(
                "SET param_a = 'sys\\x74em', param_b = system, param_c = `system`, \
                 param_d = “system”, param_e = 'it''s', throw_if_no_data_to_insert = DEFAULT;"
            ),
            BTreeMap::from([
                ("param_a".to_owned(), "system".to_owned()),
                ("param_b".to_owned(), "system".to_owned()),
                ("param_c".to_owned(), "system".to_owned()),
                ("param_d".to_owned(), "system".to_owned()),
                ("param_e".to_owned(), "it's".to_owned()),
                (
                    "throw_if_no_data_to_insert".to_owned(),
                    "DEFAULT".to_owned()
                ),
            ])
        );
        // A heredoc is a string with no escapes, also with a comma in it.
        assert_eq!(
            parse_set_assignments("SET param_d = $$sys\\tem$$, param_e = $t$a, b$t$, x = 1"),
            BTreeMap::from([
                ("param_d".to_owned(), "sys\\tem".to_owned()),
                ("param_e".to_owned(), "a, b".to_owned()),
                ("x".to_owned(), "1".to_owned()),
            ])
        );
        // A map is one value.
        assert_eq!(
            parse_set_assignments("SET param_m = {'a': [1, 2], 'b': {3: 4}}, max_threads = 1"),
            BTreeMap::from([
                ("max_threads".to_owned(), "1".to_owned()),
                (
                    "param_m".to_owned(),
                    "{'a': [1, 2], 'b': {3: 4}}".to_owned()
                ),
            ])
        );
        // A Bool setting with no value is true.
        assert_eq!(
            parse_set_assignments("SET max_threads = 2, async_insert, `implicit_select`"),
            BTreeMap::from([
                ("async_insert".to_owned(), "1".to_owned()),
                ("implicit_select".to_owned(), "1".to_owned()),
                ("max_threads".to_owned(), "2".to_owned()),
            ])
        );
        // Not settings.
        for sql in [
            "SET ROLE r1, r2",
            "SET DEFAULT ROLE r1 TO u",
            "SET TRANSACTION SNAPSHOT 1",
        ] {
            assert_eq!(parse_set_assignments(sql), BTreeMap::new(), "{sql}");
        }
    }

    /// The values that the server 26.10 takes for a Bool setting, and what
    /// `getSetting` then gives.
    #[test]
    fn bool_values_of_set() {
        for value in [
            "0", "00", "0x0", "0X00", "0x0p0", "0x0P3", "0b0", "0.0", "0e0", "0E5", "-0", "+0",
            "0_0", "false", "FALSE", "False",
        ] {
            assert!(!set_bool(value), "{value}");
        }
        for value in [
            "1", "01", "0x1", "0x1p0", "0b1", "1.0", "1e0", "true", "TRUE", "True",
        ] {
            assert!(set_bool(value), "{value}");
        }
    }

    #[test]
    fn error_codes() {
        assert_eq!(
            server_error_code("Code: 60. DB::Exception: Unknown table. (UNKNOWN_TABLE)"),
            Some(60)
        );
        assert_eq!(server_error_code("Code: 395"), Some(395));
        assert_eq!(server_error_code("502 Bad Gateway"), None);
        // The forms of the exceptions that are not a DB::Exception.
        assert_eq!(
            server_error_code(
                "Poco::Exception. Code: 1000, e.code() = 0, Bad URI syntax: URI contains invalid \
                 characters (version 26.10.4.207 (official build))"
            ),
            Some(1000)
        );
        assert_eq!(
            server_error_code("std::exception. Code: 1001, type: std::bad_alloc, e.what() = x"),
            Some(1001)
        );
        assert_eq!(
            server_error_code("Unknown exception. Code: 1002, type: X"),
            Some(1002)
        );
        assert_eq!(server_error_code("Poco::Exception. no code"), None);
    }

    #[test]
    fn error_chains() {
        let e = ClientError::DataFormat("outer: inner".into());
        assert_eq!(error_chain(&e), "data format error: outer: inner");
        let io = std::io::Error::other(ClientError::NotEnoughData);
        assert_eq!(
            error_chain(&io),
            "not enough data, probably a row type mismatches a database schema"
        );
    }

    #[test]
    fn commands_are_not_implicit_selects() {
        for sql in [
            "INSERT INTO t VALUES (1)",
            "DELETE FROM t WHERE x = 1",
            "update t SET x = 2 WHERE x = 1",
            "REPLACE TABLE t AS SELECT 1",
            "CREATE TABLE t (x UInt8) ENGINE = Memory",
            "-- c\nALTER TABLE t DELETE WHERE 1",
            "SET implicit_select = 0",
            "WITH 1 AS x INSERT INTO t VALUES (1)",
        ] {
            assert!(is_command(sql), "{sql}");
        }
        for sql in [
            "1 + 1",
            "'a'",
            "SELECT 1",
            "now() > 0",
            "replace('abc', 'b', 'x')",
            "REPLACE ('a', 'a', 'b')",
            "(replace('a', 'a', 'b'))",
            "insert('abc', 2, 'x')",
            "WITH 1 AS insert SELECT insert",
        ] {
            assert!(!is_command(sql), "{sql}");
        }
    }

    #[test]
    fn session_ids_differ() {
        assert_ne!(new_session_id(), new_session_id());
    }
}

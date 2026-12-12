//! Splits a multi-statement script the way `clickhouse-client` does
//! (`ClientBase::executeMultiQuery` in ClickHouse).
//!
//! All offsets are byte offsets. The scanner stops only at ASCII bytes, so
//! every offset that it returns is a `char` boundary of the input.

use crate::hint::{TestHint, parse_test_hint};

/// One statement of a multi-statement script.
#[derive(Debug, Clone)]
pub(crate) struct Statement {
    /// The text to send to the server: from the first non-whitespace
    /// character (leading comments included) to the end of the statement,
    /// with the semicolon.
    pub(crate) sql: String,
    /// `sql` plus the same-line trailing comment. `clickhouse-client` reads
    /// the test hints from this text and prints it for `echo`.
    pub(crate) full: String,
    pub(crate) hint: TestHint,
    /// An INSERT that takes data (`FORMAT <name>`, or `VALUES`) and has none
    /// in the text. clickhouse-client sends stdin as its data
    /// (`ClientBase::processInsertQuery`).
    pub(crate) needs_data: bool,
    /// An INSERT with data in its text (inline data). clickhouse-client also
    /// reads stdin for it, or refuses the INSERT when stdin has data and the
    /// INSERT is asynchronous (`ClientBase::processParsedSingleQuery`).
    pub(crate) inline_data: bool,
}

/// Splits a script into statements.
///
/// It follows `clickhouse-client`:
/// - The `-- Tags:` header (the first line and the `--` lines after it) is
///   not part of any statement.
/// - A statement ends at a top-level `;`. A comment on the same line after
///   the `;` belongs to that statement; this is where test hints are.
/// - The inline data of `INSERT ... FORMAT <name>` (other than `Values`)
///   ends at an empty line (`\n\n`), not at `;`. It is sent byte for byte.
/// - A `;` in parentheses ends a statement that does not parse. Such a
///   statement goes to the end of the line of the `;`.
/// - Comment-only text after the last statement is not a statement.
pub(crate) fn split_statements(text: &str) -> Vec<Statement> {
    let b = text.as_bytes();
    let mut out = Vec::new();
    let mut pos = test_tags_length(text);
    let mut echo = false;
    loop {
        pos = skip_whitespace(b, pos);
        if pos >= b.len() || !has_significant_token(&b[pos..]) {
            return out;
        }
        let begin = pos;
        let (sql_end, kind) = scan_statement_end(text, pos);
        pos = sql_end;
        match kind {
            End::Unparsable => {
                // clickhouse-client cannot parse the statement. It reads the
                // test hints from the text up to the end of the line of the
                // parse error, and goes on after that line
                // (`MultiQueryProcessingStage::PARSING_EXCEPTION`). The
                // parser stops at the `;`, at the latest.
                pos = line_end(b, pos);
            }
            End::Sql | End::Data { .. } => {
                // Consume the semicolons after the statement.
                while pos < b.len() && b[pos] == b';' {
                    pos += 1;
                    let next = skip_whitespace_and_comments(b, pos);
                    if next < b.len() && b[next] == b';' {
                        pos = next;
                    }
                }
                // Add the same-line trailing comment when the next statement
                // starts after the end of this line.
                let newline = line_end(b, pos);
                if newline <= skip_whitespace_and_comments(b, pos) {
                    pos = newline;
                }
            }
        }
        // clickhouse-client sends the statement with its semicolon. Tests
        // that read `system.query_log` see it. It sends inline data byte for
        // byte, up to the empty line: spaces at the end of the data are part
        // of the last row. The data of a last INSERT with no semicolon goes
        // to the end of the text: after `FORMAT Values`, a comment or an
        // empty line is data, not the end of the text.
        let sql = if sql_end < b.len() && b[sql_end] == b';' {
            &text[begin..=sql_end]
        } else if matches!(kind, End::Data { .. })
            || (kind == End::Sql && sql_end == b.len() && is_insert(&text[begin..]))
        {
            &text[begin..sql_end]
        } else {
            trim_end(&text[begin..sql_end])
        };
        let full = if sql_end == b.len() {
            // The last statement has no semicolon: clickhouse-client echoes
            // all the rest of the text, with its trailing newlines.
            &text[begin..]
        } else if matches!(kind, End::Data { .. }) {
            // The data is the end of the text of the statement.
            sql
        } else {
            trim_end(&text[begin..pos])
        };
        let mut hint = parse_test_hint(full);
        if let Some(e) = hint.echo {
            echo = e;
        }
        hint.echo_this = echo;
        let needs_data = match kind {
            // The parser of ClickHouse (`ParserInsertQuery`) takes no data
            // when only whitespace and one line end follow the format name
            // up to the end of the text. (An INSERT ... SELECT has data only
            // with the table function `input`: `insert_data_start`.)
            End::Data { format_end } => parser_data_start(b, format_end) == b.len(),
            End::Sql => values_without_data(sql),
            End::Unparsable => false,
        } && !from_infile(sql);
        let inline_data = match kind {
            End::Data { .. } => !needs_data,
            End::Sql => values_data(sql) == Some(true),
            End::Unparsable => false,
        };
        out.push(Statement {
            sql: sql.to_owned(),
            full: full.to_owned(),
            hint,
            needs_data,
            inline_data,
        });
    }
}

fn trim_end(s: &str) -> &str {
    s.trim_end_matches([' ', '\t', '\r', '\n'])
}

/// Returns the offset of the first `\n` at or after `pos`, or the length of
/// the text.
fn line_end(b: &[u8], pos: usize) -> usize {
    b[pos..]
        .iter()
        .position(|&c| c == b'\n')
        .map_or(b.len(), |n| pos + n)
}

/// Mirrors `getTestTagsLength`: the length of the leading `-- Tags: ...` line
/// and the `--` comment lines right after it.
fn test_tags_length(text: &str) -> usize {
    let b = text.as_bytes();
    let mut pos = 0;
    let mut first = true;
    loop {
        let line_start = pos;
        while pos < b.len() && (b[pos] == b' ' || b[pos] == b'\t') {
            pos += 1;
        }
        if !b[pos..].starts_with(b"--") {
            return line_start;
        }
        pos += 2;
        if first {
            while pos < b.len() && (b[pos] == b' ' || b[pos] == b'\t') {
                pos += 1;
            }
            if !b[pos..].starts_with(b"Tags:") {
                return 0;
            }
            pos += "Tags:".len();
            first = false;
        }
        let Some(eol) = b[pos..].iter().position(|&c| c == b'\r' || c == b'\n') else {
            return b.len();
        };
        let eol = pos + eol;
        let mut eol_len = 1;
        if eol + 1 < b.len() && (b[eol + 1] == b'\r' || b[eol + 1] == b'\n') && b[eol + 1] != b[eol]
        {
            eol_len = 2;
        }
        pos = eol + eol_len;
    }
}

/// How a statement ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    /// At a top-level `;`, or at the end of the text.
    Sql,
    /// At the end of the inline data of an INSERT: an empty line, or the end
    /// of the text. The format name ends at `format_end`.
    Data { format_end: usize },
    /// At a `;` in parentheses or brackets. No SQL statement has one there,
    /// so the statement does not parse.
    Unparsable,
}

/// Returns the offset where the statement at `start` ends (the `;`, the end
/// of the inline data, or the length of the text), and how it ends.
fn scan_statement_end(text: &str, start: usize) -> (usize, End) {
    let b = text.as_bytes();
    let mut parens = 0i32;
    let mut i = start;
    while i < b.len() {
        let c = b[i];
        match c {
            b'\'' | b'"' | b'`' => i = skip_quoted(b, i),
            _ if starts_unicode_quote(b, i) => i = skip_unicode_quoted(b, i),
            b'-' | b'#' | b'/' if starts_line_comment(&b[i..]) => i = skip_line_comment(b, i),
            b'/' if b[i..].starts_with(b"/*") => i = skip_block_comment(b, i),
            b'$' => i = dollar_token_end(b, i),
            b'(' | b'[' => {
                parens += 1;
                i += 1;
            }
            b')' | b']' => {
                parens -= 1;
                i += 1;
            }
            b';' if parens <= 0 => return (i, End::Sql),
            b';' => return (i, End::Unparsable),
            _ if is_word_byte(c) => {
                let j = word_end(b, i);
                if parens <= 0
                    && b[i..j].eq_ignore_ascii_case(b"FORMAT")
                    && let Some(data_start) = insert_data_start(text, start, j)
                {
                    // The inline data ends at an empty line: clickhouse-client
                    // looks for `\n\n` only, so an empty line of CRLF line
                    // endings does not end it. It looks from where the
                    // parser starts the data (after one line end), so
                    // `FORMAT CSV\n\nSELECT 1` has the data `\nSELECT 1`.
                    let from = parser_data_start(b, data_start);
                    let end = match find(&b[from..], b"\n\n") {
                        Some(k) => from + k,
                        None => b.len(),
                    };
                    return (
                        end,
                        End::Data {
                            format_end: data_start,
                        },
                    );
                }
                i = j;
            }
            _ => i += 1,
        }
    }
    (b.len(), End::Sql)
}

/// Tells whether the `FORMAT` keyword that ends at `format_end` starts the
/// inline data of an INSERT statement that begins at `start`, and returns the
/// offset of the data after the format name. The `Values` format is
/// excluded: its data ends at `;`, like a query.
fn insert_data_start(text: &str, start: usize, format_end: usize) -> Option<usize> {
    let b = text.as_bytes();
    if !is_insert(&text[start..format_end]) {
        return None;
    }
    let keyword = format_end - "FORMAT".len();
    let query = match insert_body(&text[start..]) {
        // The FORMAT keyword of the INSERT, not a table named `format`
        // (`INSERT INTO format VALUES (1)`).
        Some(InsertBody::Format(p)) if start + p == keyword => false,
        Some(InsertBody::Query) => true,
        // `FROM INFILE`: the data comes from the file.
        _ => return None,
    };
    // The format name is the name token after FORMAT (`ParserIdentifier`),
    // also after a comment or Unicode whitespace, or in quotes (`FORMAT
    // "CSV"`). The data starts after that token.
    let (name, j, quoted) = read_identifier(text, format_end)?;
    // clickhouse-client compares the name `Values` with case
    // (`ClientBase::analyzeMultiQueryText`): the data of `FORMAT values`
    // ends at an empty line, as for the other formats.
    if name == "Values" || (!quoted && is_clause_keyword(&name)) {
        return None;
    }
    // A `;` just after the format name is the end of the statement: the
    // parser refuses it ("You have excessive ';' symbol before data for
    // INSERT", SYNTAX_ERROR), and clickhouse-client goes on after it.
    if b.get(j) == Some(&b';') {
        return None;
    }
    if query {
        // An INSERT of a query takes data only through the table function
        // `input` (`ParserInsertQuery`); otherwise its FORMAT clause is the
        // query's, and the statement ends at `;` (`INSERT INTO t SELECT 1
        // FORMAT CSV ;`). The FORMAT clause comes after a complete operand of
        // the query, as in a SELECT (`crate::format`): `INSERT INTO t SELECT
        // * FROM input('x UInt8') FORMAT TSV`, `INSERT INTO t FROM input('x
        // UInt8') SELECT x AS format FORMAT TSV`. Where an operand starts,
        // `format` is a name (`SELECT format x FROM s`, `SELECT 1 + format`).
        if !calls_input(&text[start..keyword])
            || !crate::format::can_start_format_clause(&text[start..format_end], keyword - start)
        {
            return None;
        }
    }
    Some(j)
}

/// Returns where the parser of ClickHouse (`ParserInsertQuery`) starts the
/// data of an INSERT: after the spaces, tabs and form feeds that follow the
/// format name at `format_end`, and after one line end.
fn parser_data_start(b: &[u8], mut i: usize) -> usize {
    while i < b.len() && matches!(b[i], b' ' | b'\t' | b'\x0c') {
        i += 1;
    }
    if i < b.len() && b[i] == b'\r' {
        i += 1;
    }
    if i < b.len() && b[i] == b'\n' {
        i += 1;
    }
    i
}

/// What an INSERT inserts, read where `ParserInsertQuery` reads it: after
/// `[WITH ...] INSERT INTO [TABLE]`, the table (`[db.]name`, or `FUNCTION f(...)
/// [PARTITION BY ...]`), the column list, `FROM INFILE ...` and `SETTINGS
/// ...`, in this order. Text that the parser refuses (no INTO, a name in
/// letters that are not ASCII, another word before VALUES) is not read as an
/// INSERT here: it goes to the server, which reports the error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InsertBody {
    /// The VALUES keyword, which ends at the offset.
    Values(usize),
    /// The FORMAT keyword, at the offset.
    Format(usize),
    /// A query: SELECT, WITH, a FROM-first query (`FROM s`, not `FROM
    /// INFILE`), or a query in parentheses (`(SELECT 1)`).
    Query,
    /// `FROM INFILE`: the data comes from a file of the client, not from the
    /// text or from stdin.
    Infile,
}

/// Reads what the INSERT `sql` inserts. Returns `None` when `sql` is not an
/// INSERT that the parser accepts up to that point, or when the text ends
/// first.
fn insert_body(sql: &str) -> Option<InsertBody> {
    let b = sql.as_bytes();
    let mut t = Tokens {
        s: sql,
        i: after_insert_keyword(sql)?,
    };
    if !t.next()?.1.is_word("INTO") {
        return None;
    }
    let mut tok = t.next()?.1;
    // In `INSERT INTO table FORMAT ...`, TABLE is the keyword and FORMAT the
    // name of the table, as in the parser.
    if tok.is_word("TABLE") {
        tok = t.next()?.1;
    }
    let mut next = if tok.is_word("FUNCTION") {
        t.next()?;
        if !matches!(t.next()?.1, Tok::Group { .. }) {
            return None;
        }
        let mut next = t.next();
        // `PARTITION BY <expression>`, up to the next clause. The expression
        // is not checked: a reader that refuses a valid one would take the
        // inline data and the next statements as one statement. The next
        // clause comes only after a complete operand: the first token starts
        // the expression (`PARTITION BY format FORMAT CSV`, `PARTITION BY
        // (SELECT 1) SELECT 1`), and a token after an operator is in it (`x
        // IN (SELECT 1)`, `1 + format`).
        if next.is_some_and(|(_, k)| k.is_word("PARTITION")) {
            if !t.next()?.1.is_word("BY") {
                return None;
            }
            let start = t.i;
            let mut prev = t.next()?.1;
            let mut prev2 = None;
            next = t.next();
            while let Some((p, k)) = next
                && !((starts_insert_body(k) || k.is_word("SETTINGS"))
                    && expression_ends(&sql[start..p], k, prev, prev2))
            {
                (prev2, prev) = (Some(prev), k);
                next = t.next();
            }
        }
        next
    } else {
        // The name of the table: a word, a quoted name or a query parameter,
        // and `.` and a name after the database.
        if !matches!(tok, Tok::Word(_) | Tok::Name) {
            return None;
        }
        let mut peek = t;
        if matches!(peek.next(), Some((_, Tok::Punct(b'.')))) {
            if !matches!(peek.next()?.1, Tok::Word(_) | Tok::Name) {
                return None;
            }
            t = peek;
        }
        t.next()
    };
    // The column list.
    if let Some((p, Tok::Group { query: false })) = next
        && b[p] == b'('
    {
        next = t.next();
    }
    let mut peek = t;
    if next.is_some_and(|(_, k)| k.is_word("FROM"))
        && peek.next().is_some_and(|(_, k)| k.is_word("INFILE"))
    {
        return Some(InsertBody::Infile);
    }
    // `SETTINGS a = 1, ...`, up to the body. The values are not checked, for
    // the reason of PARTITION BY. A value is a literal or a name, with no
    // operators: any word can be one (`param_x = format FORMAT CSV`,
    // `param_x = all VALUES`), so a word of the body ends the list unless a
    // name or a value comes next: after `=`, `,`, a sign or the `.` of a name
    // (a map value can end with a `}` token: `{'a': {'b': 1}}`). A value is
    // never in parentheses (the parser refuses `a = (SELECT 1)`), so a query
    // in parentheses is always the body.
    if next.is_some_and(|(_, k)| k.is_word("SETTINGS")) {
        let mut prev = t.next()?.1;
        let mut prev2 = None;
        next = t.next();
        while let Some((_, k)) = next
            && !(matches!(k, Tok::Group { query: true })
                || (starts_insert_body(k)
                    && !matches!(prev, Tok::Punct(b'=' | b',' | b'-' | b'+'))
                    && (prev != Tok::Punct(b'.') || number_dot(prev, prev2))))
        {
            (prev2, prev) = (Some(prev), k);
            next = t.next();
        }
    }
    let (pos, tok) = next?;
    match tok {
        Tok::Word(w) if w.eq_ignore_ascii_case("VALUES") => Some(InsertBody::Values(pos + w.len())),
        Tok::Word(w) if w.eq_ignore_ascii_case("FORMAT") => Some(InsertBody::Format(pos)),
        Tok::Group { query: true } => Some(InsertBody::Query),
        _ if starts_insert_body(tok) => Some(InsertBody::Query),
        // Another token: the parser refuses the INSERT (`INSERT INTO t typo
        // VALUES`), and the server reports the error.
        _ => None,
    }
}

/// Tells whether `sql` is an INSERT statement: it starts with INSERT, or
/// with the WITH clause of an INSERT (`WITH 1 AS x INSERT INTO t ...`).
pub(crate) fn is_insert(sql: &str) -> bool {
    after_insert_keyword(sql).is_some()
}

/// Returns the offset after the INSERT keyword of the INSERT statement `sql`.
/// `ParserInsertQuery` reads a WITH clause before `INSERT INTO`: its elements
/// are expressions with an alias and queries in parentheses, so the first
/// top-level `INSERT INTO` ends it. A top-level SELECT first, other than an
/// alias, shows a query (`WITH 1 AS insert SELECT insert`).
fn after_insert_keyword(sql: &str) -> Option<usize> {
    let mut t = Tokens { s: sql, i: 0 };
    let first = t.next()?.1;
    if first.is_word("INSERT") {
        return Some(t.i);
    }
    if !first.is_word("WITH") {
        return None;
    }
    let mut prev = first;
    loop {
        let tok = t.next()?.1;
        // A word after AS is an alias (`WITH 1 AS select INSERT INTO t`).
        if tok.is_word("SELECT") && !prev.is_word("AS") {
            return None;
        }
        prev = tok;
        let mut peek = t;
        if tok.is_word("INSERT") && peek.next().is_some_and(|(_, k)| k.is_word("INTO")) {
            return Some(t.i);
        }
    }
}

/// Tells whether `tok` starts the body of an INSERT: VALUES, FORMAT, or a
/// query (SELECT, WITH, FROM, a query in parentheses).
fn starts_insert_body(tok: Tok<'_>) -> bool {
    match tok {
        Tok::Word(w) => is_one_of(&["VALUES", "FORMAT", "SELECT", "WITH", "FROM"], w),
        Tok::Group { query } => query,
        _ => false,
    }
}

/// The words before a query in parentheses that is an operand, which the
/// rules of the FORMAT clause do not know (`x = SOME (SELECT 1)`, `x
/// SIMILAR TO (SELECT 'a')`, `INTERVAL (SELECT 1) DAY`, `CASE WHEN (SELECT
/// 1)`). After a name with one of these names, `(` is a function call, which
/// the parser refuses in both readings; there the expression stays open, and
/// the split of that refused INSERT differs from clickhouse-client.
const SUBQUERY_OPERATOR_KEYWORDS: &[&str] =
    &["ANY", "ALL", "SOME", "EXISTS", "TO", "INTERVAL", "WHEN"];

/// Tells whether the PARTITION BY expression `expr` ends before the clause
/// or query `next`: `expr` ends with a complete operand. This reads `expr`
/// as an element of a select list, with the rules of the FORMAT clause
/// (`can_start_format_clause`): a keyword where an operand starts is a name
/// (`x + mod`), a word after `AS` is an alias (`x AS mod`), `2.` is a number,
/// and an operand comes after `IS [NOT] DISTINCT FROM`. `prev` and `prev2` are
/// the last two tokens of `expr`; after the `.` of a name, a name comes
/// (`t.format`). The parser reads `x (SELECT 1)` as a function call and
/// refuses the INSERT; here the query ends the expression, and the server
/// reports the syntax error.
fn expression_ends(expr: &str, next: Tok<'_>, prev: Tok<'_>, prev2: Option<Tok<'_>>) -> bool {
    if prev == Tok::Punct(b'.') && !number_dot(prev, prev2) {
        return false;
    }
    if matches!(next, Tok::Group { .. })
        && let Tok::Word(w) = prev
        && is_one_of(SUBQUERY_OPERATOR_KEYWORDS, w)
        && !prev2.is_some_and(|k| k.is_word("AS"))
    {
        return false;
    }
    let head = format!("SELECT 0, {expr} FORMAT");
    crate::format::can_start_format_clause(&head, head.len() - "FORMAT".len())
}

/// Tells whether `prev` is the `.` that ends a number (`2.`), the token
/// before it `prev2`.
fn number_dot(prev: Tok<'_>, prev2: Option<Tok<'_>>) -> bool {
    prev == Tok::Punct(b'.')
        && matches!(prev2, Some(Tok::Word(w)) if w.as_bytes()[0].is_ascii_digit())
}

pub(crate) fn is_one_of(list: &[&str], word: &str) -> bool {
    list.iter().any(|k| k.eq_ignore_ascii_case(word))
}

/// A token of `Tokens`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tok<'a> {
    Word(&'a str),
    /// A quoted name or string, a heredoc, a query parameter
    /// (`{db:Identifier}`), or text that is not ASCII (the lexer refuses
    /// it).
    Name,
    /// Text in parentheses or brackets. `query`: a query in parentheses
    /// (`(SELECT 1)`, also `((SELECT 1))`), not a column list such as
    /// `(select)` or `(select, x)`.
    Group {
        query: bool,
    },
    Punct(u8),
}

impl Tok<'_> {
    fn is_word(&self, keyword: &str) -> bool {
        matches!(self, Tok::Word(w) if w.eq_ignore_ascii_case(keyword))
    }
}

/// The tokens of SQL text, with no whitespace or comments.
#[derive(Clone, Copy)]
struct Tokens<'a> {
    s: &'a str,
    i: usize,
}

impl<'a> Tokens<'a> {
    /// Returns the offset and the next token.
    fn next(&mut self) -> Option<(usize, Tok<'a>)> {
        let b = self.s.as_bytes();
        let i = skip_whitespace_and_comments(b, self.i);
        if i >= b.len() {
            self.i = i;
            return None;
        }
        let c = b[i];
        let (end, tok) = match c {
            b'\'' | b'"' | b'`' => (skip_quoted(b, i), Tok::Name),
            _ if starts_unicode_quote(b, i) => (skip_unicode_quoted(b, i), Tok::Name),
            b'$' if heredoc_end(b, i).is_some() => (heredoc_end(b, i).unwrap(), Tok::Name),
            b'{' => (
                b[i..]
                    .iter()
                    .position(|&c| c == b'}')
                    .map_or(b.len(), |n| i + n + 1),
                Tok::Name,
            ),
            b'(' | b'[' => (
                group_end(b, i),
                Tok::Group {
                    query: group_is_query(b, i),
                },
            ),
            // The lexer of ClickHouse reads `$` as a letter of a word
            // (`$format`, `a$format`).
            _ if is_word_byte(c) || c == b'$' => {
                let j = word_end(b, i);
                (j, Tok::Word(&self.s[i..j]))
            }
            _ if !c.is_ascii() => {
                let mut j = i;
                while j < b.len()
                    && (is_word_byte(b[j]) || (!b[j].is_ascii() && utf8_space_len(b, j) == 0))
                {
                    j += 1;
                }
                (j, Tok::Name)
            }
            _ => (i + 1, Tok::Punct(c)),
        };
        self.i = end;
        Some((i, tok))
    }
}

/// Returns the offset after the `)` or `]` that closes the bracket at `i`.
pub(crate) fn group_end(b: &[u8], i: usize) -> usize {
    let mut depth = 0i32;
    let mut k = i;
    while k < b.len() {
        match b[k] {
            b'\'' | b'"' | b'`' => k = skip_quoted(b, k),
            _ if starts_unicode_quote(b, k) => k = skip_unicode_quoted(b, k),
            _ if starts_line_comment(&b[k..]) => k = skip_line_comment(b, k),
            _ if b[k..].starts_with(b"/*") => k = skip_block_comment(b, k),
            c if is_word_byte(c) => k = word_end(b, k),
            b'$' => k = dollar_token_end(b, k),
            b'(' | b'[' => {
                depth += 1;
                k += 1;
            }
            b')' | b']' => {
                depth -= 1;
                k += 1;
                if depth == 0 {
                    return k;
                }
            }
            _ => k += 1,
        }
    }
    b.len()
}

/// Tells whether the `(` at `i` starts a query (`(SELECT 1)`, `((WITH ...`,
/// `(FROM t SELECT x)`): its first word is SELECT, WITH or FROM, and a `)`,
/// `,` or `.` does not follow it (a column named `select` or `from`, or
/// `select.x` of a Nested column; the parser also reads `(SELECT .5)` as
/// columns).
fn group_is_query(b: &[u8], i: usize) -> bool {
    if b[i] != b'(' {
        return false;
    }
    let mut k = i + 1;
    loop {
        k = skip_whitespace_and_comments(b, k);
        if k < b.len() && b[k] == b'(' {
            k += 1;
        } else {
            break;
        }
    }
    let m = word_end(b, k);
    let word = &b[k..m];
    if !word.eq_ignore_ascii_case(b"SELECT")
        && !word.eq_ignore_ascii_case(b"WITH")
        && !word.eq_ignore_ascii_case(b"FROM")
    {
        return false;
    }
    let next = skip_whitespace_and_comments(b, m);
    next < b.len() && !matches!(b[next], b')' | b',' | b'.')
}

/// Tells whether `sql` calls the table function `input` (at any depth), with
/// which an `INSERT ... SELECT` reads data (`selectReadsInlineDataViaInputFunction`
/// in ClickHouse compares the name `input` exactly). The name can be quoted
/// (`` `input` ``, `"input"`, `“input”`, with the escapes of a quoted name):
/// the parser compares the decoded name.
fn calls_input(sql: &str) -> bool {
    let b = sql.as_bytes();
    let call = |name: Option<&str>, end: usize| {
        name == Some("input") && b.get(skip_whitespace_and_comments(b, end)) == Some(&b'(')
    };
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        match c {
            b'\'' => i = skip_quoted(b, i),
            b'"' | b'`' => {
                let j = skip_quoted(b, i);
                if call(unquote_identifier(&sql[i..j]).as_deref(), j) {
                    return true;
                }
                i = j;
            }
            _ if starts_unicode_quote(b, i) => {
                let j = skip_unicode_quoted(b, i);
                if call(unicode_unquoted(&sql[i..j], true), j) {
                    return true;
                }
                i = j;
            }
            _ if starts_line_comment(&b[i..]) => i = skip_line_comment(b, i),
            _ if b[i..].starts_with(b"/*") => i = skip_block_comment(b, i),
            _ if is_word_byte(c) => {
                let j = word_end(b, i);
                if call(Some(&sql[i..j]), j) {
                    return true;
                }
                i = j;
            }
            b'$' => i = dollar_token_end(b, i),
            _ => i += 1,
        }
    }
    false
}

/// Tells whether an INSERT reads its data from a file of the client (`FROM
/// INFILE` after the table and the columns): then it takes no data from the
/// text or from stdin. A table named `infile` in the query of an INSERT
/// (`SELECT ... FROM infile`) is not that clause.
fn from_infile(sql: &str) -> bool {
    insert_body(sql) == Some(InsertBody::Infile)
}

/// Tells whether `sql` is an INSERT that ends with VALUES, with only
/// whitespace and comments after it, and a `;` or nothing after that. The
/// parser of ClickHouse (`ParserInsertQuery`) then takes no data: "if values
/// followed by semicolon, the data should be null". `FORMAT Values` takes no
/// data only when spaces and one line end follow it up to the end of the
/// text: the parser refuses a `;` just after a format name ("You have
/// excessive ';' symbol before data for INSERT", SYNTAX_ERROR), so the server
/// gives that error.
fn values_without_data(sql: &str) -> bool {
    values_data(sql) == Some(false)
}

/// Tells whether `sql` is an INSERT that takes data in the `Values` format
/// (VALUES, `FORMAT Values`, or a query with `input` that ends with `FORMAT
/// Values`) and, if so, whether its text has the data: `Some(false)` as
/// `values_without_data` says, `Some(true)` when data follows. A `;` just
/// after `FORMAT Values` is a syntax error, not data: `None`.
fn values_data(sql: &str) -> Option<bool> {
    let b = sql.as_bytes();
    // The data of `FORMAT Values` (clickhouse-client compares the name with
    // case) starts after the spaces and one line end; a comment there is
    // data.
    let format_values = |format_end: usize| {
        let (name, j, _) = read_identifier(sql, format_end)?;
        if name != "Values" || b.get(j) == Some(&b';') {
            return None;
        }
        Some(parser_data_start(b, j) < b.len())
    };
    match insert_body(sql)? {
        InsertBody::Values(end) => {
            let rest = skip_whitespace_and_comments(b, end);
            Some(rest < b.len() && b[rest..] != *b";")
        }
        InsertBody::Format(p) => format_values(p + "FORMAT".len()),
        InsertBody::Query => {
            // An INSERT of a query takes data only through `input`, after
            // the `FORMAT Values` that ends the query.
            if !calls_input(sql) {
                return None;
            }
            let w = top_level_words(sql)
                .into_iter()
                .rfind(|w| w.eq_ignore_ascii_case("FORMAT"))?;
            format_values(w.as_ptr() as usize - sql.as_ptr() as usize + w.len())
        }
        InsertBody::Infile => None,
    }
}

/// Tells whether `word` (any case) is a word of `sql` outside quotes,
/// heredocs and comments, also in parentheses.
pub(crate) fn has_word(sql: &str, word: &str) -> bool {
    let b = sql.as_bytes();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        match c {
            b'\'' | b'"' | b'`' => i = skip_quoted(b, i),
            _ if starts_unicode_quote(b, i) => i = skip_unicode_quoted(b, i),
            _ if starts_line_comment(&b[i..]) => i = skip_line_comment(b, i),
            _ if b[i..].starts_with(b"/*") => i = skip_block_comment(b, i),
            _ if is_word_byte(c) || is_dollar_word(b, i) => {
                let j = word_end(b, i);
                if sql[i..j].eq_ignore_ascii_case(word) {
                    return true;
                }
                i = j;
            }
            b'$' => i = dollar_token_end(b, i),
            _ => i += 1,
        }
    }
    false
}

/// Returns the words of `sql` outside quotes, heredocs, comments and
/// parentheses.
fn top_level_words(sql: &str) -> Vec<&str> {
    let b = sql.as_bytes();
    let mut words = Vec::new();
    let mut depth = 0i32;
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        match c {
            b'\'' | b'"' | b'`' => i = skip_quoted(b, i),
            _ if starts_unicode_quote(b, i) => i = skip_unicode_quoted(b, i),
            _ if starts_line_comment(&b[i..]) => i = skip_line_comment(b, i),
            _ if b[i..].starts_with(b"/*") => i = skip_block_comment(b, i),
            b'(' | b'[' => {
                depth += 1;
                i += 1;
            }
            b')' | b']' => {
                depth -= 1;
                i += 1;
            }
            _ if is_word_byte(c) || is_dollar_word(b, i) => {
                let j = word_end(b, i);
                if depth == 0 {
                    words.push(&sql[i..j]);
                }
                i = j;
            }
            b'$' => i = dollar_token_end(b, i),
            _ => i += 1,
        }
    }
    words
}

/// SQL words that can follow a column or an alias named `format`, as in
/// `INSERT INTO t SELECT format FROM s` or `SELECT ALL format FORMAT CSV`. No
/// input or output format has such a name, so after FORMAT they show an
/// identifier, not the FORMAT clause.
const CLAUSE_KEYWORDS: &[&str] = &[
    "FORMAT",
    "FROM",
    "WHERE",
    "PREWHERE",
    "AS",
    "AND",
    "OR",
    "NOT",
    "IN",
    "IS",
    "LIKE",
    "ILIKE",
    "BETWEEN",
    "GROUP",
    "ORDER",
    "LIMIT",
    "OFFSET",
    "HAVING",
    "QUALIFY",
    "WINDOW",
    "UNION",
    "EXCEPT",
    "INTERSECT",
    "JOIN",
    "INNER",
    "LEFT",
    "RIGHT",
    "FULL",
    "CROSS",
    "ARRAY",
    "ON",
    "USING",
    "SETTINGS",
    "INTO",
    "ASC",
    "DESC",
    "NULLS",
    "COLLATE",
    "WITH",
    "THEN",
    "ELSE",
    "END",
    "WHEN",
    "OVER",
    "GLOBAL",
    "DIV",
    "MOD",
    "REGEXP",
    "FINAL",
    "SAMPLE",
    "FILL",
    "TIES",
    "BY",
];

pub(crate) fn is_clause_keyword(word: &str) -> bool {
    CLAUSE_KEYWORDS.iter().any(|k| k.eq_ignore_ascii_case(word))
}

/// Tells if a single-line comment starts here: `--`, `//`, `# ` or `#!`
/// (`Lexer::nextTokenImpl` in ClickHouse).
pub(crate) fn starts_line_comment(b: &[u8]) -> bool {
    b.starts_with(b"--") || b.starts_with(b"//") || b.starts_with(b"#!") || b.starts_with(b"# ")
}

/// Returns the offset after the quoted text that starts at `i`. A backslash
/// escapes the next byte, and a doubled quote is an escaped quote.
pub(crate) fn skip_quoted(b: &[u8], i: usize) -> usize {
    let q = b[i];
    let mut j = i + 1;
    while j < b.len() {
        if b[j] == b'\\' {
            j += 2;
            continue;
        }
        if b[j] == q {
            if j + 1 < b.len() && b[j + 1] == q {
                j += 2;
                continue;
            }
            return j + 1;
        }
        j += 1;
    }
    b.len()
}

/// Tells if a text in Unicode quotes starts at `i`: a string literal in `‘…’`
/// or an identifier in `“…”` (`Lexer::nextTokenImpl` in ClickHouse: the
/// opening quote and at least three more bytes).
pub(crate) fn starts_unicode_quote(b: &[u8], i: usize) -> bool {
    i + 5 < b.len() && b[i] == 0xE2 && b[i + 1] == 0x80 && matches!(b[i + 2], 0x98 | 0x9C)
}

/// Returns the offset after the text in Unicode quotes that starts at `i`
/// (see `starts_unicode_quote`). Mirrors `quotedStringWithUnicodeQuotes` of
/// the ClickHouse lexer: there is no escape inside, and a text with no
/// closing quote goes to the end.
pub(crate) fn skip_unicode_quoted(b: &[u8], i: usize) -> usize {
    let close = [0xE2, 0x80, b[i + 2] + 1];
    find(&b[i + 3..], &close).map_or(b.len(), |k| i + 3 + k + close.len())
}

/// Returns the text in the Unicode quotes when all of `s` is one quoted
/// text: a name in `“…”` (`identifier`) or a string in `‘…’`.
pub(crate) fn unicode_unquoted(s: &str, identifier: bool) -> Option<&str> {
    let (open, close) = if identifier {
        ("“", "”")
    } else {
        ("‘", "’")
    };
    s.strip_prefix(open)?
        .strip_suffix(close)
        .filter(|inner| !inner.contains(close))
}

/// Returns the offset of the newline that ends the line comment at `i`.
pub(crate) fn skip_line_comment(b: &[u8], i: usize) -> usize {
    b[i..]
        .iter()
        .position(|&c| c == b'\n')
        .map_or(b.len(), |n| i + n)
}

/// Returns the offset after the block comment at `i`. Block comments nest in
/// ClickHouse.
pub(crate) fn skip_block_comment(b: &[u8], i: usize) -> usize {
    let mut depth = 0;
    let mut j = i;
    while j + 1 < b.len() {
        if b[j] == b'/' && b[j + 1] == b'*' {
            depth += 1;
            j += 2;
        } else if b[j] == b'*' && b[j + 1] == b'/' {
            depth -= 1;
            j += 2;
            if depth == 0 {
                return j;
            }
        } else {
            j += 1;
        }
    }
    b.len()
}

/// Returns the end offset of the `$tag$ ... $tag$` heredoc that starts at
/// `i`, or `None` when the `$` at `i` does not start one.
pub(crate) fn heredoc_end(b: &[u8], i: usize) -> Option<usize> {
    let tag_end = i + 1 + b[i + 1..].iter().position(|&c| c == b'$')?;
    if !b[i + 1..tag_end].iter().all(|&c| is_word_byte(c)) {
        return None;
    }
    let delim = &b[i..=tag_end];
    let end = find(&b[tag_end + 1..], delim)?;
    Some(tag_end + 1 + end + delim.len())
}

pub(crate) fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn skip_whitespace(b: &[u8], mut i: usize) -> usize {
    while i < b.len() && is_space(b[i]) {
        i += 1;
    }
    i
}

pub(crate) fn is_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | b'\r' | b'\x0c' | b'\x0b')
}

/// Returns the length of the Unicode whitespace character at `i`, or 0. The
/// ClickHouse lexer skips these (`skipWhitespacesUTF8`): U+0085, U+00A0,
/// U+180E, U+2000..U+200D, U+2028, U+2029, U+202F, U+205F, U+2060, U+3000
/// and U+FEFF.
pub(crate) fn utf8_space_len(b: &[u8], i: usize) -> usize {
    let c = &b[i..];
    if c.len() > 1 && c[0] == 0xC2 && (c[1] == 0x85 || c[1] == 0xA0) {
        return 2;
    }
    if c.len() > 2
        && matches!(
            (c[0], c[1], c[2]),
            (0xE1, 0xA0, 0x8E)
                | (0xE2, 0x80, 0x80..=0x8D | 0xA8 | 0xA9 | 0xAF)
                | (0xE2, 0x81, 0x9F | 0xA0)
                | (0xE3, 0x80, 0x80)
                | (0xEF, 0xBB, 0xBF)
        )
    {
        return 3;
    }
    0
}

pub(crate) fn skip_whitespace_and_comments(b: &[u8], mut i: usize) -> usize {
    while i < b.len() {
        let n = utf8_space_len(b, i);
        if is_space(b[i]) {
            i += 1;
        } else if n > 0 {
            i += n;
        } else if starts_line_comment(&b[i..]) {
            i = skip_line_comment(b, i);
        } else if b[i..].starts_with(b"/*") {
            i = skip_block_comment(b, i);
        } else {
            return i;
        }
    }
    i
}

fn has_significant_token(b: &[u8]) -> bool {
    skip_whitespace_and_comments(b, 0) < b.len()
}

/// Returns the first word of a statement in upper case, after comments,
/// whitespace and opening parentheses.
pub(crate) fn leading_keyword(sql: &str) -> String {
    let (i, j) = leading_word(sql.as_bytes());
    sql[i..j].to_ascii_uppercase()
}

/// Tells if a statement starts with `(` (after whitespace and comments), as
/// `(SELECT 1) UNION ALL (SELECT 2)`.
pub(crate) fn starts_with_paren(sql: &str) -> bool {
    let b = sql.as_bytes();
    b.get(skip_whitespace_and_comments(b, 0)) == Some(&b'(')
}

/// Tells if the first word of a statement is the name of a function call, as
/// `replace` in `replace('a', 'a', 'b')`.
pub(crate) fn leading_word_is_call(sql: &str) -> bool {
    let b = sql.as_bytes();
    let (i, j) = leading_word(b);
    i < j && b.get(skip_whitespace_and_comments(b, j)) == Some(&b'(')
}

/// Returns the start and the end of the first word of a statement.
fn leading_word(b: &[u8]) -> (usize, usize) {
    let mut i = skip_whitespace_and_comments(b, 0);
    while i < b.len() && b[i] == b'(' {
        i = skip_whitespace_and_comments(b, i + 1);
    }
    let mut j = i;
    while j < b.len() && is_word_byte(b[j]) {
        j += 1;
    }
    (i, j)
}

pub(crate) fn is_word_byte(c: u8) -> bool {
    c == b'_' || c.is_ascii_alphanumeric()
}

/// Returns the end of the word that starts at `i`, or `i` when no word
/// starts there. As in the ClickHouse lexer, `$` is a letter of a word
/// (`a$b`, `f$format`): it does not end the word, and it does not start a
/// heredoc there. A number (`1$a$`), or a word that starts with a digit,
/// ends at `$`.
pub(crate) fn word_end(b: &[u8], mut i: usize) -> usize {
    let dollar = !b.get(i).is_some_and(u8::is_ascii_digit);
    while i < b.len() && (is_word_byte(b[i]) || (dollar && b[i] == b'$')) {
        i += 1;
    }
    i
}

/// Returns the end of the token at the `$` at `i`, as the ClickHouse lexer
/// reads it: a heredoc (`$tag$ ... $tag$`), a word (`$a`, `$a$b$`), or a `$`
/// alone.
pub(crate) fn dollar_token_end(b: &[u8], i: usize) -> usize {
    if let Some(end) = heredoc_end(b, i) {
        return end;
    }
    if is_dollar_word(b, i) {
        word_end(b, i)
    } else {
        i + 1
    }
}

/// Tells whether a word starts at the `$` at `i` (`$a`, `$a$b$`): a letter
/// follows it, and it does not start a heredoc.
pub(crate) fn is_dollar_word(b: &[u8], i: usize) -> bool {
    b[i] == b'$' && b.get(i + 1).is_some_and(|&c| is_word_byte(c)) && heredoc_end(b, i).is_none()
}

/// Reads the name (an identifier, `ParserIdentifier` of ClickHouse) that
/// starts after `i`, after whitespace and comments: a word, a name in
/// backquotes or double quotes (with the escapes of ClickHouse,
/// `unquote_identifier`), or a name in `“…”` (no escapes). Returns the name,
/// the end of its token, and whether it is quoted. An empty quoted name is not
/// a name: the parser refuses it.
pub(crate) fn read_identifier(text: &str, i: usize) -> Option<(String, usize, bool)> {
    let b = text.as_bytes();
    let k = skip_whitespace_and_comments(b, i);
    let c = *b.get(k)?;
    let (name, end, quoted) = if c == b'`' || c == b'"' {
        let m = skip_quoted(b, k);
        (unquote_identifier(&text[k..m])?, m, true)
    } else if starts_unicode_quote(b, k) {
        let m = skip_unicode_quoted(b, k);
        (unicode_unquoted(&text[k..m], true)?.to_owned(), m, true)
    } else if is_word_byte(c) || is_dollar_word(b, k) {
        let m = word_end(b, k);
        (text[k..m].to_owned(), m, false)
    } else {
        return None;
    };
    (!name.is_empty()).then_some((name, end, quoted))
}

/// Returns the name in a quoted identifier (`` `a b` `` or `"a b"`, all of
/// `s`), decoded as the ClickHouse parser does
/// (`readBackQuotedStringWithSQLStyle`, `parseComplexEscapeSequence`): a
/// doubled quote is a quote; `\xHH` is the byte HH; `\N` is nothing; `\a`,
/// `\b`, `\e`, `\f`, `\n`, `\r`, `\t`, `\v` and `\0` are control characters;
/// a backslash before `\`, `'`, `"`, `` ` ``, `/`, `=` or a control character
/// is removed; before any other character it stays (`\d` is `\d`).
pub(crate) fn unquote_identifier(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let q = *b.first()?;
    if b.len() < 2 || b[b.len() - 1] != q {
        return None;
    }
    let inner = &b[1..b.len() - 1];
    let mut out = Vec::with_capacity(inner.len());
    let mut i = 0;
    while i < inner.len() {
        let c = inner[i];
        if c == b'\\' {
            let e = *inner.get(i + 1)?;
            i += 2;
            match e {
                b'x' => {
                    let hex = inner.get(i..i + 2)?;
                    if !hex.iter().all(u8::is_ascii_hexdigit) {
                        return None;
                    }
                    out.push(u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()?);
                    i += 2;
                }
                b'N' => {}
                _ => {
                    let d = match e {
                        b'a' => 0x07,
                        b'b' => 0x08,
                        b'e' => 0x1B,
                        b'f' => 0x0C,
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'v' => 0x0B,
                        b'0' => 0,
                        _ => e,
                    };
                    if !matches!(d, b'\\' | b'\'' | b'"' | b'`' | b'/' | b'=') && d > 31 {
                        out.push(b'\\');
                    }
                    out.push(d);
                }
            }
        } else if c == q && inner.get(i + 1) == Some(&q) {
            out.push(q);
            i += 2;
        } else {
            out.push(c);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sqls(text: &str) -> Vec<String> {
        split_statements(text).into_iter().map(|s| s.sql).collect()
    }

    #[test]
    fn split() {
        let cases: &[(&str, &str, &[&str])] = &[
            ("single without semicolon", "SELECT 1", &["SELECT 1"]),
            (
                "several",
                "SELECT 1;\nSELECT 2;\n",
                &["SELECT 1;", "SELECT 2;"],
            ),
            (
                "semicolon in string",
                "SELECT 'a;b'; SELECT 2",
                &["SELECT 'a;b';", "SELECT 2"],
            ),
            (
                "escaped quote",
                r"SELECT 'a\';b'; SELECT 2",
                &[r"SELECT 'a\';b';", "SELECT 2"],
            ),
            (
                "doubled quote",
                "SELECT 'a'';b'; SELECT 2",
                &["SELECT 'a'';b';", "SELECT 2"],
            ),
            (
                "semicolon in identifier",
                "SELECT 1 AS `a;b`; SELECT 2",
                &["SELECT 1 AS `a;b`;", "SELECT 2"],
            ),
            (
                "inline data of an INSERT after WITH",
                "WITH 1 AS x INSERT INTO t FORMAT TSV\nrow\n\nSELECT 77;\nSELECT 2;",
                &[
                    "WITH 1 AS x INSERT INTO t FORMAT TSV\nrow",
                    "SELECT 77;",
                    "SELECT 2;",
                ],
            ),
            (
                "inline data of an INSERT with a quoted input",
                "INSERT INTO t SELECT * FROM `input`('s String') FORMAT TSV\nrow\n\nSELECT 77;",
                &[
                    "INSERT INTO t SELECT * FROM `input`('s String') FORMAT TSV\nrow",
                    "SELECT 77;",
                ],
            ),
            (
                "semicolon in Unicode quotes",
                "SELECT ‘a;b’ AS “c;d”; SELECT length(‘a;b’); SELECT ‘a\\’; SELECT 2",
                &[
                    "SELECT ‘a;b’ AS “c;d”;",
                    "SELECT length(‘a;b’);",
                    "SELECT ‘a\\’;",
                    "SELECT 2",
                ],
            ),
            (
                "semicolon in line comment",
                "SELECT 1 -- a;b\n; SELECT 2",
                &["SELECT 1 -- a;b\n;", "SELECT 2"],
            ),
            (
                "semicolon in block comment",
                "SELECT /* a;b */ 1; SELECT 2",
                &["SELECT /* a;b */ 1;", "SELECT 2"],
            ),
            (
                "nested block comment",
                "SELECT /* a /* b; */ c; */ 1; SELECT 2",
                &["SELECT /* a /* b; */ c; */ 1;", "SELECT 2"],
            ),
            (
                "heredoc",
                "SELECT $$a;'b$$; SELECT $x$;$x$",
                &["SELECT $$a;'b$$;", "SELECT $x$;$x$"],
            ),
            (
                "trailing comment only",
                "SELECT 1;\n-- the end\n",
                &["SELECT 1;"],
            ),
            ("empty", "  \n-- only a comment\n", &[]),
            (
                "tags header is skipped",
                "-- Tags: no-fasttest\n-- Tag no-fasttest: reason\n\nSELECT 1;",
                &["SELECT 1;"],
            ),
            (
                "leading comment stays with its statement",
                "SELECT 1;\n-- next\nSELECT 2;",
                &["SELECT 1;", "-- next\nSELECT 2;"],
            ),
            (
                "insert data ends at an empty line",
                "INSERT INTO t FORMAT CSV\n1,'a;b'\n2,c;\n\nSELECT 1;",
                &["INSERT INTO t FORMAT CSV\n1,'a;b'\n2,c;", "SELECT 1;"],
            ),
            (
                "insert data keeps the spaces at its end",
                "INSERT INTO t FORMAT TSV\nAB \n\nSELECT 1;",
                &["INSERT INTO t FORMAT TSV\nAB ", "SELECT 1;"],
            ),
            (
                "insert data at the end of the text is sent as it is",
                "INSERT INTO t FORMAT TSV\nAB \n",
                &["INSERT INTO t FORMAT TSV\nAB \n"],
            ),
            (
                // clickhouse-client looks for `\n\n` only.
                "an empty CRLF line does not end insert data",
                "INSERT INTO t FORMAT CSV\r\nabc\r\n\r\nSELECT 1;",
                &["INSERT INTO t FORMAT CSV\r\nabc\r\n\r\nSELECT 1;"],
            ),
            (
                "a semicolon in parentheses ends a statement that does not parse",
                "SELECT (1; SELECT 2;\nSELECT 3;",
                &["SELECT (1;", "SELECT 3;"],
            ),
            (
                "a semicolon in brackets ends a statement that does not parse",
                "SELECT [1;\nSELECT 2;",
                &["SELECT [1;", "SELECT 2;"],
            ),
            (
                "an unmatched parenthesis without a semicolon on its line",
                "SELECT (1\nSELECT 2;\nSELECT 3;",
                &["SELECT (1\nSELECT 2;", "SELECT 3;"],
            ),
            (
                // As clickhouse-client (`ClientBase::adjustQueryEnd`): the
                // statement ends at the first newline after the `;`, also in a
                // block comment. Then `b */` gives a syntax error.
                "a block comment after a semicolon ends at its first newline",
                "SELECT 1; /* a\nb */\nSELECT 2;",
                &["SELECT 1;", "b */\nSELECT 2;"],
            ),
            (
                "insert values ends at a semicolon",
                "INSERT INTO t FORMAT Values (1);\nSELECT 1;",
                &["INSERT INTO t FORMAT Values (1);", "SELECT 1;"],
            ),
            (
                "format of a select is not insert data",
                "SELECT 1 FORMAT TSV;\nSELECT 2;",
                &["SELECT 1 FORMAT TSV;", "SELECT 2;"],
            ),
            (
                "insert select with a column named format",
                "INSERT INTO t SELECT format FROM s;\nSELECT 1;",
                &["INSERT INTO t SELECT format FROM s;", "SELECT 1;"],
            ),
            (
                "insert select from input has inline data",
                "INSERT INTO t SELECT x FROM input('x UInt8') FORMAT TSV\n1;\n2\n\nSELECT 1;",
                &[
                    "INSERT INTO t SELECT x FROM input('x UInt8') FORMAT TSV\n1;\n2",
                    "SELECT 1;",
                ],
            ),
            (
                "insert select with a format alias",
                "INSERT INTO t SELECT 1 AS format FROM numbers(1);\nSELECT 1;",
                &[
                    "INSERT INTO t SELECT 1 AS format FROM numbers(1);",
                    "SELECT 1;",
                ],
            ),
            (
                "insert select with an implicit alias after format",
                "INSERT INTO t SELECT format x FROM s;\nSELECT 1;",
                &["INSERT INTO t SELECT format x FROM s;", "SELECT 1;"],
            ),
            (
                "insert select with format DIV",
                "INSERT INTO t SELECT format DIV 2 FROM s;\nSELECT 1;",
                &["INSERT INTO t SELECT format DIV 2 FROM s;", "SELECT 1;"],
            ),
            (
                "insert select with FROM in a heredoc before format",
                "INSERT INTO t SELECT $$ FROM $$, format x FROM s;\nSELECT 1;",
                &[
                    "INSERT INTO t SELECT $$ FROM $$, format x FROM s;",
                    "SELECT 1;",
                ],
            ),
            (
                "insert select with format GLOBAL IN after FROM",
                "INSERT INTO t SELECT x FROM s WHERE format GLOBAL IN (1);\nSELECT 1;",
                &[
                    "INSERT INTO t SELECT x FROM s WHERE format GLOBAL IN (1);",
                    "SELECT 1;",
                ],
            ),
            (
                "insert with format before the data",
                "INSERT INTO t (a) SETTINGS async_insert = 0 FORMAT CSV\n1\n\nSELECT 1;",
                &[
                    "INSERT INTO t (a) SETTINGS async_insert = 0 FORMAT CSV\n1",
                    "SELECT 1;",
                ],
            ),
            (
                "double semicolon",
                "SELECT 1;;\nSELECT 2",
                &["SELECT 1;", "SELECT 2"],
            ),
            (
                "multibyte text",
                "SELECT 'ё;'; SELECT '\u{1F600}' -- é\n;",
                &["SELECT 'ё;';", "SELECT '\u{1F600}' -- é\n;"],
            ),
            (
                "semicolon in a // comment",
                "SELECT 1 // a;b\n; SELECT 2",
                &["SELECT 1 // a;b\n;", "SELECT 2"],
            ),
            (
                "same-line // comment stays with its statement",
                "SELECT 1; // μs\nSELECT 2;",
                &["SELECT 1;", "SELECT 2;"],
            ),
            (
                "unicode whitespace only",
                "SELECT 1;\n\u{00A0}\u{2028}\u{FEFF}",
                &["SELECT 1;"],
            ),
            (
                "the empty line is looked for after one line end",
                "INSERT INTO t FORMAT CSV\n\nSELECT 3;",
                &["INSERT INTO t FORMAT CSV\n\nSELECT 3;"],
            ),
            (
                "insert select without input takes no data",
                "INSERT INTO t SELECT 1 FROM numbers(1) FORMAT CSV ;\nSELECT 7;",
                &[
                    "INSERT INTO t SELECT 1 FROM numbers(1) FORMAT CSV ;",
                    "SELECT 7;",
                ],
            ),
            (
                "insert select with input takes data",
                "INSERT INTO t SELECT * FROM input('x UInt8') FORMAT CSV ;\n\nSELECT 7;",
                &[
                    "INSERT INTO t SELECT * FROM input('x UInt8') FORMAT CSV ;",
                    "SELECT 7;",
                ],
            ),
            (
                "insert of a query in parentheses takes no data",
                "INSERT INTO t (SELECT 1) FORMAT CSV ;\nSELECT 7;",
                &["INSERT INTO t (SELECT 1) FORMAT CSV ;", "SELECT 7;"],
            ),
            (
                "insert of a from-first query takes no data",
                "INSERT INTO t FROM numbers(1) FORMAT CSV ;\nSELECT 7;",
                &["INSERT INTO t FROM numbers(1) FORMAT CSV ;", "SELECT 7;"],
            ),
            (
                "quoted table and a comment before format",
                "INSERT INTO `t` FORMAT CSV\n1\n2\n\nINSERT INTO t -- rows.\nFORMAT CSV\n3\n\nSELECT 1;",
                &[
                    "INSERT INTO `t` FORMAT CSV\n1\n2",
                    "INSERT INTO t -- rows.\nFORMAT CSV\n3",
                    "SELECT 1;",
                ],
            ),
            (
                "a column named select and a table named from",
                "INSERT INTO s (select) FORMAT CSV\n1\n\nINSERT INTO from SETTINGS async_insert = 0 FORMAT CSV\n2\n\nSELECT 1;",
                &[
                    "INSERT INTO s (select) FORMAT CSV\n1",
                    "INSERT INTO from SETTINGS async_insert = 0 FORMAT CSV\n2",
                    "SELECT 1;",
                ],
            ),
            (
                "a table named format after a query parameter",
                "INSERT INTO {db:Identifier}.format VALUES (1);\nSELECT 7;",
                &[
                    "INSERT INTO {db:Identifier}.format VALUES (1);",
                    "SELECT 7;",
                ],
            ),
            (
                "a dollar sign is a letter of a table name",
                "INSERT INTO $format VALUES (1);\nINSERT INTO a$format VALUES (2);\nSELECT 7;",
                &[
                    "INSERT INTO $format VALUES (1);",
                    "INSERT INTO a$format VALUES (2);",
                    "SELECT 7;",
                ],
            ),
            (
                "a table function and a table in unicode quotes",
                "INSERT INTO FUNCTION null('x UInt8') FORMAT CSV\n1\n\n\
                 INSERT INTO TABLE FUNCTION null('x UInt8') FORMAT CSV\n2\n\n\
                 INSERT INTO “t” FORMAT CSV\n3\n\nSELECT 7;",
                &[
                    "INSERT INTO FUNCTION null('x UInt8') FORMAT CSV\n1",
                    "INSERT INTO TABLE FUNCTION null('x UInt8') FORMAT CSV\n2",
                    "INSERT INTO “t” FORMAT CSV\n3",
                    "SELECT 7;",
                ],
            ),
            (
                "a nested column of a column named select",
                "INSERT INTO n (select.x) FORMAT TSV\n[1]\n\nSELECT 7;",
                &["INSERT INTO n (select.x) FORMAT TSV\n[1]", "SELECT 7;"],
            ),
            (
                "insert of a query in two parentheses",
                "INSERT INTO t ((SELECT 1)) FORMAT CSV ;\nSELECT 7;",
                &["INSERT INTO t ((SELECT 1)) FORMAT CSV ;", "SELECT 7;"],
            ),
            (
                "format values in lower case ends at an empty line",
                "INSERT INTO t FORMAT values (1);\nSELECT 7;\n\nSELECT 8;",
                &["INSERT INTO t FORMAT values (1);\nSELECT 7;", "SELECT 8;"],
            ),
            (
                "the data of a last insert goes to the end of the text",
                "SELECT 1;\nINSERT INTO t FORMAT Values /* c */\n",
                &["SELECT 1;", "INSERT INTO t FORMAT Values /* c */\n"],
            ),
            (
                "an empty line after format values is data",
                "INSERT INTO t FORMAT Values\n\n",
                &["INSERT INTO t FORMAT Values\n\n"],
            ),
            ("a last query is trimmed", "SELECT 1\n\n", &["SELECT 1"]),
            (
                // The format name is the next token after FORMAT.
                "a comment, quotes or Unicode whitespace before the format name",
                "INSERT INTO x FORMAT /* rows */ CSV\none\n\n\
                 INSERT INTO x FORMAT -- c\nCSV\ntwo\n\n\
                 INSERT INTO x FORMAT \"CSV\"\nthree\n\n\
                 INSERT INTO x FORMAT `CSV`\nfour\n\n\
                 INSERT INTO x FORMAT\u{00A0}CSV\nfive\n\nSELECT 1;",
                &[
                    "INSERT INTO x FORMAT /* rows */ CSV\none",
                    "INSERT INTO x FORMAT -- c\nCSV\ntwo",
                    "INSERT INTO x FORMAT \"CSV\"\nthree",
                    "INSERT INTO x FORMAT `CSV`\nfour",
                    "INSERT INTO x FORMAT\u{00A0}CSV\nfive",
                    "SELECT 1;",
                ],
            ),
            (
                "a quoted Values format ends at a semicolon",
                "INSERT INTO t FORMAT \"Values\" (1);\nSELECT 7;",
                &["INSERT INTO t FORMAT \"Values\" (1);", "SELECT 7;"],
            ),
            (
                "a dollar sign in a word does not start a heredoc",
                "SELECT 1 AS a$x$; SELECT 2 AS b$x$",
                &["SELECT 1 AS a$x$;", "SELECT 2 AS b$x$"],
            ),
            (
                // A `;` just after the format name ends the INSERT
                // (SYNTAX_ERROR), also after a column `format` at the start of
                // the select list.
                "a column named format after SELECT ALL",
                "INSERT INTO t FROM input('format String') SELECT ALL format FORMAT CSV;\nSELECT 1;",
                &[
                    "INSERT INTO t FROM input('format String') SELECT ALL format FORMAT CSV;",
                    "SELECT 1;",
                ],
            ),
            (
                // The lexer reads `1` as a number: `$a$` starts a heredoc.
                "a number ends at a dollar sign",
                "SELECT 1$a$; SELECT 2 AS $a$",
                &["SELECT 1$a$; SELECT 2 AS $a$"],
            ),
            (
                "a word that ends with format is not the format keyword",
                "INSERT INTO t SELECT x AS f$format CSV FROM input('x UInt8');\nSELECT 7;",
                &[
                    "INSERT INTO t SELECT x AS f$format CSV FROM input('x UInt8');",
                    "SELECT 7;",
                ],
            ),
            (
                // With FROM INFILE the parser takes no data: the next line is
                // the rest of the statement (SYNTAX_ERROR).
                "insert from infile has no inline data",
                "INSERT INTO t FROM INFILE 'f' FORMAT CSV\n1\n\nSELECT 7;",
                &["INSERT INTO t FROM INFILE 'f' FORMAT CSV\n1\n\nSELECT 7;"],
            ),
            (
                "insert of a from-first query in parentheses takes no data",
                "INSERT INTO t (FROM numbers(1) SELECT 1) FORMAT CSV ;\nSELECT 7;",
                &[
                    "INSERT INTO t (FROM numbers(1) SELECT 1) FORMAT CSV ;",
                    "SELECT 7;",
                ],
            ),
            (
                "a subquery in partition by is in the expression",
                "INSERT INTO FUNCTION null('x UInt8') PARTITION BY x IN (SELECT 1) FORMAT CSV\n1\n\nSELECT 7;",
                &[
                    "INSERT INTO FUNCTION null('x UInt8') PARTITION BY x IN (SELECT 1) FORMAT CSV\n1",
                    "SELECT 7;",
                ],
            ),
            (
                "a setting value named format",
                "INSERT INTO t SETTINGS param_x = format FORMAT CSV\n1\n\nSELECT 7;",
                &[
                    "INSERT INTO t SETTINGS param_x = format FORMAT CSV\n1",
                    "SELECT 7;",
                ],
            ),
        ];
        for (name, input, want) in cases {
            assert_eq!(sqls(input), *want, "{name}");
        }
        // The end of the PARTITION BY expression and of the SETTINGS values
        // (clickhouse-client 26.10.4.207: the inline data ends at the empty
        // line, then `SELECT 7`).
        for header in [
            "FUNCTION null('x UInt8') PARTITION BY x + mod",
            "FUNCTION null('x UInt8') PARTITION BY x AS mod",
            "FUNCTION null('x UInt8') PARTITION BY 2.",
            "FUNCTION null('x UInt8') PARTITION BY x IS NOT DISTINCT FROM (SELECT 1)",
            "FUNCTION null('x UInt8') PARTITION BY x IS DISTINCT FROM format",
            "FUNCTION null('x UInt8') PARTITION BY x = SOME (SELECT 1)",
            "FUNCTION null('x UInt8') PARTITION BY x = ANY (SELECT 1)",
            "FUNCTION null('x UInt8') PARTITION BY x SIMILAR TO (SELECT 'a')",
            "FUNCTION null('x UInt8') PARTITION BY NOT format",
            "FUNCTION null('x UInt8') PARTITION BY t.format",
            "t SETTINGS param_x = all",
            "t SETTINGS param_x = mod",
            "t SETTINGS param_x = not",
            "t SETTINGS param_x = 2.",
            "t SETTINGS max_threads = 1, format = 2",
            "t SETTINGS param_x = {'a': {'b': 1}}",
            "FUNCTION null('x DateTime') PARTITION BY x + INTERVAL (SELECT 1) DAY",
            "FUNCTION null('x UInt8') PARTITION BY CASE WHEN (SELECT 1) THEN 1 END",
        ] {
            let insert = format!("INSERT INTO {header} FORMAT CSV\n1");
            assert_eq!(
                sqls(&format!("{insert}\n\nSELECT 7;")),
                [insert.as_str(), "SELECT 7;"],
                "{header}"
            );
        }
    }

    /// An INSERT with data in its text. With data in stdin too,
    /// clickhouse-client 26.10 refuses it (NOT_IMPLEMENTED, `async_insert`
    /// is 1 by default) or inserts both.
    #[test]
    fn insert_inline_data() {
        let cases: &[(&str, &[bool])] = &[
            ("INSERT INTO t VALUES (1)", &[true]),
            ("INSERT INTO t VALUES (1); SELECT 1", &[true, false]),
            (
                "INSERT INTO t (v) SETTINGS async_insert = 0 VALUES (1)",
                &[true],
            ),
            ("INSERT INTO t FORMAT CSV\n1\n", &[true]),
            ("INSERT INTO t FORMAT CSV 1", &[true]),
            ("INSERT INTO t FORMAT CSV\n1\n\nSELECT 1", &[true, false]),
            ("INSERT INTO t FORMAT Values (1)", &[true]),
            ("INSERT INTO t FORMAT Values -- c", &[true]),
            (
                "INSERT INTO t SELECT x FROM input('x UInt8') FORMAT CSV\n1\n",
                &[true],
            ),
            (
                "INSERT INTO t SELECT x FROM input('x UInt8') FORMAT Values (1)",
                &[true],
            ),
            // No data in the text.
            ("INSERT INTO t VALUES", &[false]),
            ("INSERT INTO t VALUES ;", &[false]),
            ("INSERT INTO t FORMAT CSV", &[false]),
            ("INSERT INTO t FORMAT Values", &[false]),
            (
                "INSERT INTO t SELECT x FROM input('x UInt8') FORMAT CSV",
                &[false],
            ),
            ("INSERT INTO t SELECT 1", &[false]),
            ("INSERT INTO t SELECT * FROM s FORMAT CSV", &[false]),
            ("INSERT INTO t FROM INFILE 'f' FORMAT CSV", &[false]),
            ("INSERT INTO t FROM INFILE 'f' FORMAT Values (1)", &[false]),
            // A syntax error: `;` just after the format name.
            ("INSERT INTO t FORMAT Values; SELECT 7", &[false, false]),
            ("INSERT INTO t FORMAT CSV; SELECT 7", &[false, false]),
            ("EXPLAIN INSERT INTO t VALUES (1)", &[false]),
            ("SELECT 'VALUES (1)'", &[false]),
            // The WITH clause of an INSERT, and a quoted name of `input`.
            ("WITH 1 AS x INSERT INTO t VALUES (1)", &[true]),
            (
                "WITH 1 AS x INSERT INTO t FORMAT TSV\nrow\n\nSELECT 1",
                &[true, false],
            ),
            (
                "WITH (SELECT 2) AS y, z AS (SELECT 3) INSERT INTO t SELECT * FROM input('s String') FORMAT TSV\nrow\n",
                &[true],
            ),
            ("WITH 1 AS insert SELECT insert FORMAT TSV", &[false]),
            (
                "INSERT INTO t SELECT * FROM `input`('s String') FORMAT TSV\nrow\n",
                &[true],
            ),
            (
                "INSERT INTO t SELECT * FROM \"inp\\x75t\"('s String') FORMAT TSV\nrow\n",
                &[true],
            ),
            (
                "INSERT INTO t SELECT * FROM “input”('s String') FORMAT TSV\nrow\n",
                &[true],
            ),
            // The parser compares the name with case, and a string is not a
            // name.
            (
                "INSERT INTO t SELECT * FROM `INPUT`('s String') FORMAT TSV\nrow\n",
                &[false],
            ),
            (
                "INSERT INTO t SELECT * FROM s WHERE 'input'('s') FORMAT TSV\nrow\n",
                &[false],
            ),
        ];
        for (input, want) in cases {
            let got: Vec<bool> = split_statements(input)
                .iter()
                .map(|s| s.inline_data)
                .collect();
            assert_eq!(got, *want, "{input:?}");
        }
    }

    /// Which statements are INSERTs that take their data from stdin. The
    /// rules are those of `ParserInsertQuery` (ClickHouse 26.10); each `true`
    /// case reads stdin in clickhouse-client 26.10, or fails with
    /// NO_DATA_TO_INSERT when stdin is empty.
    #[test]
    fn insert_needs_data() {
        let cases: &[(&str, &[bool])] = &[
            ("INSERT INTO t FORMAT CSV", &[true]),
            ("INSERT INTO t FORMAT CSV \t\n", &[true]),
            ("INSERT INTO t FORMAT CSV\r\n", &[true]),
            ("INSERT INTO t VALUES", &[true]),
            ("insert into t (a, b) values;", &[true]),
            ("INSERT INTO t VALUES /* none */ ; SELECT 1", &[true, false]),
            ("INSERT INTO t VALUES -- none", &[true]),
            ("INSERT INTO t SETTINGS async_insert = 1 VALUES", &[true]),
            (
                "INSERT INTO t SELECT x FROM input('x UInt8') FORMAT TSV",
                &[true],
            ),
            ("SELECT 1;\nINSERT INTO t FORMAT CSV\n", &[false, true]),
            ("WITH 1 AS x INSERT INTO t FORMAT TSV", &[true]),
            ("with 1 as x /* c */ insert -- c\n into t values", &[true]),
            (
                "INSERT INTO t SELECT * FROM `input`('s String') FORMAT TSV",
                &[true],
            ),
            ("WITH 1 AS insert SELECT insert FORMAT TSV", &[false]),
            ("WITH x AS (INSERT INTO t VALUES) SELECT 1", &[false]),
            ("WITH 1 AS select INSERT INTO t FORMAT TSV", &[true]),
            // Data after the format name, or after VALUES.
            ("INSERT INTO t FORMAT CSV 1", &[false]),
            ("INSERT INTO t FORMAT CSV\n\n", &[false]),
            ("INSERT INTO t FORMAT CSV\n1\n\nSELECT 1", &[false, false]),
            ("INSERT INTO t VALUES (1)", &[false]),
            (
                "INSERT INTO t VALUES (1); INSERT INTO t VALUES",
                &[false, true],
            ),
            // No data to take.
            ("INSERT INTO t SELECT 1", &[false]),
            ("INSERT INTO t SELECT * FROM values('x UInt8', 1)", &[false]),
            ("INSERT INTO t SELECT * FROM s FORMAT CSV", &[false]),
            ("INSERT INTO t SELECT 'input(' FROM s FORMAT CSV", &[false]),
            ("INSERT INTO t SELECT ‘input(’ FROM s FORMAT CSV", &[false]),
            (
                "INSERT INTO t SELECT * FROM (SELECT x FROM input /* f */ ('x UInt8')) FORMAT CSV",
                &[true],
            ),
            ("SELECT * FROM t FORMAT CSV", &[false]),
            ("EXPLAIN INSERT INTO t VALUES", &[false]),
            // The data comes from a file of the client.
            (
                "INSERT INTO t (c) FROM INFILE '/dev/null' SETTINGS max_block_size = 0 FORMAT Values;",
                &[false],
            ),
            ("INSERT INTO t FROM INFILE '/dev/null' FORMAT CSV", &[false]),
            ("SELECT 'VALUES'", &[false]),
            // `FORMAT Values` takes no data only at the end of the text. With
            // a `;` just after it, the server gives SYNTAX_ERROR.
            ("INSERT INTO t FORMAT Values", &[true]),
            ("INSERT INTO t FORMAT Values\n", &[true]),
            ("INSERT INTO t FORMAT Values; SELECT 7", &[false, false]),
            ("INSERT INTO t FORMAT Values -- c", &[false]),
            ("INSERT INTO t FORMAT Values /* c */\n", &[false]),
            ("INSERT INTO t FORMAT Values\n\n", &[false]),
            // A `;` just after a format name ends the statement (no data).
            ("INSERT INTO t FORMAT CSV; SELECT 7", &[false, false]),
            // A table named `format` (after INTO, INTO TABLE or a `.`); in
            // `INTO table FORMAT`, TABLE is the keyword and FORMAT the table.
            (
                "SELECT 1;\nINSERT INTO format VALUES -- c\n",
                &[false, true],
            ),
            ("INSERT INTO TABLE format VALUES -- c", &[true]),
            ("INSERT INTO db.format VALUES -- c", &[true]),
            ("INSERT INTO db . format VALUES -- c", &[true]),
            ("INSERT INTO format (x) VALUES -- c", &[true]),
            ("INSERT INTO table FORMAT Values -- c", &[true]),
            ("INSERT INTO \"t\" FORMAT Values -- c", &[false]),
            // An INSERT of a query without `input` takes no data.
            (
                "INSERT INTO t SELECT 1 FROM s FORMAT CSV ;\nSELECT 7;",
                &[false, false],
            ),
            (
                "SELECT 5;\nINSERT INTO t FROM numbers(1) FORMAT Values",
                &[false, false],
            ),
            ("INSERT INTO t (SELECT 1) FORMAT Values", &[false]),
            ("INSERT INTO t (select) FORMAT CSV", &[true]),
            (
                "INSERT INTO t SELECT * FROM input('x UInt8') FORMAT Values",
                &[true],
            ),
            (
                "INSERT INTO t SELECT * FROM input('x UInt8') FORMAT Values -- c",
                &[false],
            ),
            // A FROM-first query with input, a table named `infile`, and a
            // column named `format` in the select list.
            (
                "INSERT INTO t FROM input('a UInt8') SELECT a FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t WITH infile AS (SELECT 1) SELECT r.a FROM infile CROSS JOIN input('a UInt8') AS r FORMAT CSV",
                &[true],
            ),
            ("INSERT INTO t SELECT * FROM infile", &[false]),
            (
                "INSERT INTO t FROM input('format UInt8') SELECT format FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t FROM input('a UInt8, format UInt8') SELECT a, format FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t FROM numbers(1) SELECT 1 UNION ALL SELECT format FROM input('format UInt8') FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t SELECT 1 FROM numbers(1) UNION ALL SELECT format x FROM input('format UInt8, x UInt8') FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t FROM input('a UInt8') SELECT a FORMAT \"Values\"",
                &[true],
            ),
            // FORMAT after a complete operand of the query: ALL after BY, an
            // alias or an operand named `format`.
            (
                "INSERT INTO t SELECT v FROM input('v UInt8') ORDER BY ALL FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t SELECT v FROM input('v UInt8') GROUP BY ALL FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t FROM input('v UInt8') SELECT v AS format FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t FROM input('format UInt8') SELECT 1 + format FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t SELECT format FROM input('format UInt8') ORDER BY format FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t SELECT DISTINCT format FROM input('format UInt8') FORMAT CSV",
                &[true],
            ),
            // FORMAT where the select list starts (`SELECT ALL`, `TOP 1`,
            // `DISTINCT ON (...)`) and after LIMIT or OFFSET is a name.
            (
                "INSERT INTO t FROM input('format String') SELECT ALL format FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t FROM input('format String') SELECT TOP 1 format FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t FROM input('format String') SELECT DISTINCT ON (format) format FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t FROM input('format UInt8') SELECT toString(format) LIMIT format FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t FROM input('format UInt8') SELECT toString(format) OFFSET format FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO t SELECT * FROM input('format String') LIMIT 1 FORMAT CSV",
                &[true],
            ),
            // The format name is the next token after FORMAT.
            ("INSERT INTO t FORMAT \"CSV\"", &[true]),
            ("INSERT INTO t FORMAT /* c */ CSV", &[true]),
            ("INSERT INTO t FORMAT \"Values\"", &[true]),
            // The other parts of the INSERT, in the order of the parser.
            (
                "INSERT INTO FUNCTION null('x UInt8') PARTITION BY x % 2 VALUES",
                &[true],
            ),
            (
                "INSERT INTO t SETTINGS async_insert = 0, max_threads = 'auto' VALUES",
                &[true],
            ),
            ("INSERT INTO t (a, b,) VALUES", &[true]),
            (
                "INSERT INTO t SETTINGS async_insert = true, `max_threads` = 2 VALUES",
                &[true],
            ),
            ("INSERT INTO t SETTINGS async_insert VALUES", &[true]),
            ("INSERT INTO t SETTINGS a.b = 1 VALUES", &[true]),
            (
                "INSERT INTO t SETTINGS max_threads = DEFAULT VALUES",
                &[true],
            ),
            (
                "INSERT INTO t SETTINGS max_bytes_ratio_before_external_group_by = 0.5, \
                 max_bytes_ratio_before_external_sort = 1e-5, \
                 max_bytes_ratio_before_external_join = .5, max_threads = 1 VALUES",
                &[true],
            ),
            (
                "INSERT INTO FUNCTION null('v UInt8') PARTITION BY v AS w VALUES",
                &[true],
            ),
            (
                "INSERT INTO FUNCTION null('v UInt8') PARTITION BY v % 2 + intDiv(v, 3) VALUES",
                &[true],
            ),
            (
                "INSERT INTO FUNCTION null('v UInt8') PARTITION BY (v, 1) (v) VALUES",
                &[true],
            ),
            (
                "INSERT INTO t (a) FROM INFILE '/dev/null' COMPRESSION 'none' SETTINGS max_threads = 1 FORMAT CSV",
                &[false],
            ),
            // A word that the parser refuses before VALUES: the INSERT goes to
            // the server, which gives SYNTAX_ERROR.
            ("INSERT INTO t typo VALUES", &[false]),
            ("INSERT INTO t (a) typo VALUES", &[false]),
            ("INSERT INTO FUNCTION null('v UInt8') typo VALUES", &[false]),
            ("INSERT INTO default.t.x VALUES", &[false]),
            // The values of SETTINGS and the PARTITION BY expression are not
            // checked: these forms are valid (clickhouse-client 26.10:
            // NO_DATA_TO_INSERT).
            (
                "INSERT INTO t SETTINGS param_x = a.b, \
                 max_bytes_ratio_before_external_group_by = 0x1p-3 VALUES",
                &[true],
            ),
            (
                "INSERT INTO FUNCTION null('v String') PARTITION BY splitByChar(',', v)[1] VALUES",
                &[true],
            ),
            (
                "INSERT INTO FUNCTION null('v String') PARTITION BY v NOT BETWEEN 'a' AND 'b' VALUES",
                &[true],
            ),
            (
                "INSERT INTO FUNCTION null('v String') PARTITION BY toDate(v) + INTERVAL 1 DAY VALUES",
                &[true],
            ),
            (
                "INSERT INTO FUNCTION null('v String') PARTITION BY DATE '2020-01-01' VALUES",
                &[true],
            ),
            // The next clause comes only after a complete operand of the
            // PARTITION BY expression or of a SETTINGS value (clickhouse-client
            // 26.10: NO_DATA_TO_INSERT, or the query runs).
            (
                "INSERT INTO FUNCTION null('x UInt8') PARTITION BY x IN (SELECT 1) VALUES",
                &[true],
            ),
            (
                "INSERT INTO FUNCTION null('x UInt8') PARTITION BY (SELECT 1) SELECT 1",
                &[false],
            ),
            (
                "INSERT INTO FUNCTION null('x UInt8') PARTITION BY x AS w (SELECT 1)",
                &[false],
            ),
            (
                "INSERT INTO FUNCTION null('format UInt8') PARTITION BY format FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO FUNCTION null('format UInt8') PARTITION BY 1 + format FORMAT CSV",
                &[true],
            ),
            (
                "INSERT INTO FUNCTION null('x UInt8') PARTITION BY x IS NOT DISTINCT FROM 1 VALUES",
                &[true],
            ),
            ("INSERT INTO t SETTINGS param_x = values VALUES", &[true]),
            ("INSERT INTO t SETTINGS param_x = all VALUES", &[true]),
            ("INSERT INTO t SETTINGS param_x = mod VALUES", &[true]),
            (
                "INSERT INTO t SETTINGS param_x = {'a': {'b': 1}} VALUES",
                &[true],
            ),
            (
                "INSERT INTO FUNCTION null('x UInt8') PARTITION BY x + mod VALUES",
                &[true],
            ),
            (
                "INSERT INTO t SETTINGS max_threads = 1 (SELECT 1, 2)",
                &[false],
            ),
            ("INSERT INTO t (FROM numbers(1) SELECT 1, 2)", &[false]),
            ("INSERT INTO t (from) VALUES", &[true]),
        ];
        for (input, want) in cases {
            let got: Vec<bool> = split_statements(input)
                .iter()
                .map(|s| s.needs_data)
                .collect();
            assert_eq!(got, *want, "{input:?}");
        }
    }

    #[test]
    fn top_level_words_skip_literals_and_comments() {
        let cases: &[(&str, &str, &[&str])] = &[
            (
                "literals, heredocs, comments and parentheses",
                "SELECT a, 'b c', `d`, \"e\", $$f g$$, $t$h$t$ -- i\nFROM (SELECT j) /* k */",
                &["SELECT", "a", "FROM"],
            ),
            (
                "FROM in a heredoc",
                "INSERT INTO t SELECT $$x FROM y$$ FROM (SELECT z)",
                &["INSERT", "INTO", "t", "SELECT", "FROM"],
            ),
            (
                "Unicode quotes",
                "SELECT ‘b FROM c’, “d e” FROM t",
                &["SELECT", "FROM", "t"],
            ),
            (
                // The lexer reads `$a$b$` as one word.
                "a dollar sign in an identifier does not start a heredoc",
                "SELECT 1 AS $a$b$ FROM t",
                &["SELECT", "1", "AS", "$a$b$", "FROM", "t"],
            ),
            (
                "a dollar sign is a letter of a word",
                "SELECT 6 AS f$format, a$x$ FROM t$x$",
                &["SELECT", "6", "AS", "f$format", "a$x$", "FROM", "t$x$"],
            ),
        ];
        for (name, input, want) in cases {
            assert_eq!(top_level_words(input), *want, "{name}");
        }
    }

    /// The names of the ClickHouse 26.10 parser for quoted identifiers (the
    /// columns of a `CREATE TABLE` with these names, in `system.columns`).
    #[test]
    fn quoted_identifiers() {
        for (input, want) in [
            ("`a``b`", Some("a`b")),
            ("\"c\"\"d\"", Some("c\"d")),
            ("`\\x53`", Some("S")),
            ("`T\\x53VWithNames`", Some("TSVWithNames")),
            ("`e\\Nf`", Some("ef")),
            ("`g\\th`", Some("g\th")),
            ("`i\\dj`", Some("i\\dj")),
            ("`k\\\\l`", Some("k\\l")),
            ("`m\\/n`", Some("m/n")),
            ("`o\\=p`", Some("o=p")),
            ("`q\\'r`", Some("q'r")),
            ("\"s\\\"t\"", Some("s\"t")),
            ("`u\\`v`", Some("u`v")),
            ("`w\\0x`", Some("w\0x")),
            ("`y\\az`", Some("y\u{7}z")),
            ("`\\é`", Some("\\é")),
            // The parser refuses these.
            ("`T\\x5`", None),
            ("`a\\`", None),
        ] {
            assert_eq!(unquote_identifier(input).as_deref(), want, "{input}");
        }
        assert_eq!(
            read_identifier("FORMAT /* c */ “TSV” x", 6),
            Some(("TSV".to_owned(), 24, true))
        );
        assert_eq!(read_identifier("FORMAT ``", 6), None);
        assert_eq!(read_identifier("FORMAT 'CSV'", 6), None);
        assert_eq!(
            read_identifier("FORMAT $a$b$;", 6),
            Some(("$a$b$".to_owned(), 12, false))
        );
    }

    #[test]
    fn trailing_hint() {
        let stmts = split_statements(
            "SELECT throwIf(1); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }\nSELECT 2;",
        );
        assert_eq!(stmts.len(), 2);
        assert_eq!(
            stmts[0].full,
            "SELECT throwIf(1); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }"
        );
        assert_eq!(stmts[0].hint.server_errors, vec![395]);
        assert!(!stmts[1].hint.expects_error());
    }

    #[test]
    fn hint_of_a_statement_that_does_not_parse() {
        // clickhouse-client reads the hint from the line of the parse error,
        // and goes on after that line.
        let stmts =
            split_statements("SELECT (1; SELECT 2; -- { clientError SYNTAX_ERROR }\nSELECT 93;");
        assert_eq!(stmts.len(), 2);
        assert_eq!(stmts[0].sql, "SELECT (1;");
        assert_eq!(
            stmts[0].full,
            "SELECT (1; SELECT 2; -- { clientError SYNTAX_ERROR }"
        );
        assert_eq!(stmts[0].hint.client_errors, vec![62]);
        assert_eq!(stmts[1].sql, "SELECT 93;");
        assert!(!stmts[1].hint.expects_error());
    }

    #[test]
    fn inline_data_text_and_hints() {
        // clickhouse-client echoes the data as it is, and reads the test hints
        // in the query, the data and the trailing comment.
        let stmts = split_statements("INSERT INTO t FORMAT TSV\nAB \n\nSELECT 1;");
        assert_eq!(stmts[0].full, "INSERT INTO t FORMAT TSV\nAB ");
        let stmts =
            split_statements("INSERT INTO t FORMAT TSV\nx\t-- { serverError 27 }\n\nSELECT 1;");
        assert_eq!(stmts.len(), 2);
        assert_eq!(
            stmts[0].sql,
            "INSERT INTO t FORMAT TSV\nx\t-- { serverError 27 }"
        );
        assert_eq!(stmts[0].hint.server_errors, vec![27]);
        assert!(!stmts[1].hint.expects_error());
    }

    #[test]
    fn hint_on_next_line_is_leading() {
        // clickhouse-client takes only the same-line comment as the trailing
        // comment. A hint on the next line is a leading comment of the next
        // statement, and an error hint in a leading comment is ignored.
        let stmts = split_statements("SELECT 1;\n-- { serverError 60 }\nSELECT 2;");
        assert_eq!(stmts.len(), 2);
        assert!(!stmts[0].hint.expects_error());
        assert!(!stmts[1].hint.expects_error());
    }

    #[test]
    fn hint_inside_statement() {
        let stmts = split_statements("SELECT x -- { serverError UNKNOWN_IDENTIFIER }\n;");
        assert_eq!(stmts.len(), 1);
        assert_eq!(stmts[0].hint.server_errors, vec![47]);
        // A hint in Unicode quotes is text, not a hint.
        let stmts = split_statements("SELECT ‘-- { serverError 60 }’; SELECT 2;");
        assert_eq!(stmts.len(), 2);
        assert!(!stmts[0].hint.expects_error());
    }

    #[test]
    fn echo() {
        let stmts = split_statements(
            "SELECT 1;\n-- { echoOn }\nSELECT 2; -- two\nSELECT 3;\n-- { echoOff }\nSELECT 4;\nSELECT 5; -- { echo }\n",
        );
        assert_eq!(stmts.len(), 5);
        let echo: Vec<bool> = stmts.iter().map(|s| s.hint.echo_this).collect();
        assert_eq!(echo, [false, true, true, false, true]);
        assert_eq!(stmts[1].full, "-- { echoOn }\nSELECT 2; -- two");
    }

    #[test]
    fn leading_keywords() {
        assert_eq!(leading_keyword("  -- c\n/* d */ (select 1)"), "SELECT");
        assert_eq!(leading_keyword("insert into t values (1)"), "INSERT");
        assert_eq!(leading_keyword("-- only a comment"), "");
        assert_eq!(leading_keyword("// c\nSELECT 1"), "SELECT");
        // The whitespace characters of ClickHouse `skipWhitespacesUTF8`
        // (test 01280_unicode_whitespaces_lexer).
        assert_eq!(
            leading_keyword("\u{0085}\u{00A0} \u{2000}\u{200A}\u{2028}SELECT\u{2029} 1"),
            "SELECT"
        );
        for c in [
            '\u{0085}', '\u{00A0}', '\u{180E}', '\u{2000}', '\u{2005}', '\u{200A}', '\u{200B}',
            '\u{200D}', '\u{2028}', '\u{2029}', '\u{202F}', '\u{205F}', '\u{2060}', '\u{3000}',
            '\u{FEFF}',
        ] {
            assert_eq!(
                leading_keyword(&format!("{c}(select 1)")),
                "SELECT",
                "{c:?}"
            );
        }
        // Other non-ASCII characters are not whitespace.
        for c in ['\u{00A1}', '\u{2010}', '\u{2030}', '\u{3001}', '\u{FEFE}'] {
            assert_eq!(leading_keyword(&format!("{c}SELECT 1")), "", "{c:?}");
        }
    }

    #[test]
    fn hint_after_unicode_whitespace_and_slash_comment() {
        // A `//` comment is a comment token, so it can hold a test hint.
        let stmts = split_statements("SELECT x; // { serverError UNKNOWN_IDENTIFIER }\n");
        assert_eq!(stmts[0].hint.server_errors, vec![47]);
        // Unicode whitespace does not end the leading comments: an error hint
        // there is ignored.
        let stmts = split_statements("\u{00A0}-- { serverError 60 }\nSELECT 1;");
        assert!(!stmts[0].hint.expects_error());
    }

    #[test]
    fn keeps_semicolon() {
        // clickhouse-client sends the semicolon; system.query_log shows it.
        let stmts = split_statements("SELECT 1; -- c\nSELECT 2\n");
        assert_eq!(stmts.len(), 2);
        assert_eq!(stmts[0].sql, "SELECT 1;");
        assert_eq!(stmts[1].sql, "SELECT 2");
    }

    #[test]
    fn echo_of_last_statement_without_semicolon() {
        // clickhouse-client echoes the rest of the text, with the newlines.
        let stmts = split_statements("SELECT 1;\nSELECT 2\n\n");
        assert_eq!(stmts.len(), 2);
        assert_eq!(stmts[0].full, "SELECT 1;");
        assert_eq!(stmts[1].full, "SELECT 2\n\n");
        assert_eq!(stmts[1].sql, "SELECT 2");
    }
}

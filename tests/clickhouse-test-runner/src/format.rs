//! The output formats that the shim can write, and the `FORMAT` clause of a
//! query.

use crate::split::{
    dollar_token_end, group_end, is_dollar_word, is_insert, is_one_of, is_space, is_word_byte,
    leading_keyword, read_identifier, skip_block_comment, skip_line_comment, skip_quoted,
    skip_unicode_quoted, skip_whitespace_and_comments, starts_line_comment, starts_unicode_quote,
    utf8_space_len, word_end,
};

/// How the shim writes a result set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutputFormat {
    pub(crate) name: String,
    /// A header line with the column names.
    pub(crate) names: bool,
    /// A header line with the column types.
    pub(crate) types: bool,
    /// Top-level strings are not escaped.
    pub(crate) raw: bool,
    /// The `Null` format: nothing is written.
    pub(crate) discard: bool,
    pub(crate) supported: bool,
}

impl OutputFormat {
    pub(crate) fn tab_separated() -> Self {
        Self::new("TabSeparated")
    }

    fn new(name: &str) -> Self {
        let mut f = OutputFormat {
            name: name.to_owned(),
            names: false,
            types: false,
            raw: false,
            discard: false,
            supported: true,
        };
        // Format names are case-insensitive.
        match name.to_ascii_lowercase().as_str() {
            "tabseparated" | "tsv" => {}
            "tabseparatedwithnames" | "tsvwithnames" => f.names = true,
            "tabseparatedwithnamesandtypes" | "tsvwithnamesandtypes" => {
                f.names = true;
                f.types = true;
            }
            "tabseparatedraw" | "tsvraw" | "raw" => f.raw = true,
            "tabseparatedrawwithnames" | "tsvrawwithnames" | "rawwithnames" => {
                f.raw = true;
                f.names = true;
            }
            "tabseparatedrawwithnamesandtypes"
            | "tsvrawwithnamesandtypes"
            | "rawwithnamesandtypes" => {
                f.raw = true;
                f.names = true;
                f.types = true;
            }
            "null" => f.discard = true,
            _ => f.supported = false,
        }
        f
    }
}

/// The leading keywords of the statements that return a result set. The shim
/// runs these with `Query::fetch_native` and the other statements with
/// `Query::execute`. `KILL QUERY` and `KILL MUTATION` return the matched
/// queries or mutations. `BACKUP` and `RESTORE` return the id and the status
/// of the operation. `FROM` starts the FROM-first syntax (`FROM t SELECT x`)
/// and the pipe syntax (`FROM t |> ...`).
const RESULT_KEYWORDS: &[&str] = &[
    "SELECT", "WITH", "SHOW", "DESC", "DESCRIBE", "EXISTS", "EXPLAIN", "CHECK", "KILL", "BACKUP",
    "RESTORE", "FROM",
];

pub(crate) fn returns_rows(sql: &str) -> bool {
    let k = leading_keyword(sql);
    // `WITH 1 AS x INSERT INTO t ...` is an INSERT.
    RESULT_KEYWORDS.contains(&k.as_str()) && !(k == "WITH" && is_insert(sql))
}

/// Removes a top-level `FORMAT <name>` clause from a result-set statement and
/// returns the statement and the format.
///
/// clickhouse-rs reads the result as `Native` and the shim writes it as
/// `TabSeparated`, so only the `TabSeparated` family and `Null` can be
/// written. A statement with another format fails.
pub(crate) fn split_output_format(sql: &str) -> (String, OutputFormat) {
    match find_format_clause(sql) {
        None => (sql.to_owned(), OutputFormat::tab_separated()),
        Some((start, end, name)) => (
            format!("{}{}", &sql[..start], &sql[end..]),
            OutputFormat::new(&name),
        ),
    }
}

/// SQL words after which an operand comes: an expression, a name or a table.
/// A `format` after such a word is an identifier, as in `SELECT format result`
/// (the column `format` with the alias `result`), not the FORMAT clause. The
/// FORMAT clause comes after a complete query, so never after these words.
/// Where an operand starts, these words are names (`ORDER BY offset FORMAT
/// Vertical`, `word_ends_operand`). Words that are often column names and
/// can also be an alias (`table`) are not here: in `ORDER BY x table FORMAT
/// Vertical` the word ends an operand.
const OPERAND_KEYWORDS: &[&str] = &[
    "SELECT", "DISTINCT", "FROM", "JOIN", "WHERE", "PREWHERE", "HAVING", "QUALIFY", "BY", "ON",
    "USING", "AND", "OR", "NOT", "IN", "LIKE", "ILIKE", "BETWEEN", "AS", "WHEN", "THEN", "ELSE",
    "CASE", "DIV", "MOD", "REGEXP", "LIMIT", "OFFSET",
];

/// The words of `OPERAND_KEYWORDS` that can also start an operand. The other
/// words of the list cannot: where an operand starts (after `SELECT`, `,`,
/// `(` or an operator), they are names, as in `SELECT a, mod FORMAT TSV` or
/// `ORDER BY on FORMAT TSV`. `SELECT` and `FROM` start a query only where
/// `query_start` says.
const OPERAND_START_KEYWORDS: &[&str] = &["DISTINCT", "NOT", "CASE"];

/// The words of `OPERAND_KEYWORDS` that are also keywords after `NOT`, where
/// an operand starts (`a NOT IN (1)`, `a NOT LIKE 'b'`).
const AFTER_NOT_KEYWORDS: &[&str] = &["IN", "LIKE", "ILIKE", "BETWEEN", "REGEXP"];

/// Returns the position of a top-level `FORMAT <name>` clause: the last
/// `FORMAT` followed by the name of an output format.
///
/// A statement has one clause, and more only in an EXPLAIN (see
/// `extra_format_clauses`). After the last clause, the server accepts only a
/// SETTINGS clause. With more clauses (`SELECT 99 FORMAT Native FORMAT TSV`)
/// or other text after the last one (`FORMAT TSV SETTINGS a = 1 UNION ALL
/// SELECT 2`), the statement has none here: it goes to the server as it is,
/// and the server gives SYNTAX_ERROR. To remove a clause would make it valid.
fn find_format_clause(sql: &str) -> Option<(usize, usize, String)> {
    let b = sql.as_bytes();
    let mut count = 0;
    let mut last = None;
    scan_format_keywords(sql, |i, j| {
        // `ORDER BY format DESC` and `FROM format t` end the query too: a
        // word after FORMAT that is not a format name shows an identifier
        // named `format`.
        let (name, m, _) = read_identifier(sql, j)?;
        if is_format_name(&name) {
            count += 1;
            last = Some((i, m, name));
        }
        None::<()>
    });
    let (i, m, name) = last?;
    let allowed = extra_format_clauses(sql).is_none_or(|extra| count <= 1 + extra);
    (allowed && ends_query(b, m)).then_some((i, m, name))
}

/// Returns how many more FORMAT clauses than one an EXPLAIN can have: one for
/// each level of `EXPLAIN AST`, which keeps the clause of the explained
/// statement (`EXPLAIN AST SELECT 1 FORMAT TSV FORMAT TSV`, `EXPLAIN AST
/// EXPLAIN AST SELECT 1 FORMAT TSV FORMAT TSV FORMAT TSV`). `None` for an
/// EXPLAIN of an INSERT (of any kind, `EXPLAIN SYNTAX INSERT INTO t FORMAT TSV
/// FORMAT TSV`): the INSERT keeps its FORMAT, and the server can read the
/// text after it as data, so the count is not checked.
fn extra_format_clauses(sql: &str) -> Option<usize> {
    let b = sql.as_bytes();
    let word = |i: usize| {
        let k = skip_whitespace_and_comments(b, i);
        (k, word_end(b, k))
    };
    let is = |(k, j): (usize, usize), w: &str| b[k..j].eq_ignore_ascii_case(w.as_bytes());
    let mut extra = 0;
    let mut i = 0;
    loop {
        let explain = word(i);
        if !is(explain, "EXPLAIN") {
            let start = explain.0;
            return if i > 0 && is_insert(&sql[start..]) {
                None
            } else {
                Some(extra)
            };
        }
        // The kind (none for PLAN).
        i = explain.1;
        let kind = word(i);
        if is(kind, "AST") {
            extra += 1;
        }
        let two_words = [
            ("QUERY", "TREE"),
            ("TABLE", "OVERRIDE"),
            ("CURRENT", "TRANSACTION"),
        ];
        if ["AST", "SYNTAX", "PLAN", "PIPELINE", "ESTIMATE"]
            .iter()
            .any(|w| is(kind, w))
        {
            i = kind.1;
        } else if let Some((_, second)) = two_words.iter().find(|(first, _)| is(kind, first))
            && is(word(kind.1), second)
        {
            i = word(kind.1).1;
        }
        // The settings: `name = value`, separated by commas
        // (`EXPLAIN AST optimize = 0, graph = 0`).
        loop {
            let name = word(i);
            let eq = skip_whitespace_and_comments(b, name.1);
            if name.0 == name.1 || b.get(eq) != Some(&b'=') {
                break;
            }
            i = word(eq + 1).1;
            let comma = skip_whitespace_and_comments(b, i);
            if b.get(comma) != Some(&b',') {
                break;
            }
            i = comma + 1;
        }
    }
}

/// Tells whether the word FORMAT at `at`, the last word of `head`, can start
/// the FORMAT clause of the query in `head`: it comes at the top level, after
/// a complete operand. In `INSERT INTO t SELECT format x FROM input('format
/// UInt8') FORMAT CSV`, only the second FORMAT can.
pub(crate) fn can_start_format_clause(head: &str, at: usize) -> bool {
    scan_format_keywords(head, |i, _| (i == at).then_some(())).is_some()
}

/// The token before, as `scan_format_keywords` keeps it.
#[derive(Clone, Copy, Default)]
struct Prev<'a> {
    /// The word, when the token is a word.
    word: Option<&'a str>,
    /// The DISTINCT of `UNION DISTINCT` (or EXCEPT, INTERSECT).
    set_distinct: bool,
    /// The pipe `|>`.
    pipe: bool,
    /// The `.` of a name (`t.`).
    dot: bool,
    /// The TOP of `SELECT TOP`.
    top: bool,
    /// The ON of `DISTINCT ON`.
    distinct_on: bool,
    /// The end of `TOP <n>` or `TOP (<n>)`, and the WITH after it.
    top_count: bool,
    top_with: bool,
}

/// Calls `f` with the start and the end of each top-level FORMAT word of
/// `sql` that comes after a complete operand, where the FORMAT clause can
/// start. Returns the first `Some` of `f`.
fn scan_format_keywords<T>(sql: &str, mut f: impl FnMut(usize, usize) -> Option<T>) -> Option<T> {
    let b = sql.as_bytes();
    let mut depth = 0i32;
    // Tells if the token before can end an operand (a name, a literal, `)`,
    // the asterisk `*`), after which the FORMAT clause can come. After
    // `SELECT`, `,` or an operator, an operand starts, so `format` there is an
    // identifier. A `.` does not change it (`t.x`, the number `2.`).
    let mut after_operand = false;
    let mut prev = Prev::default();
    // The depth of the `(` of `TOP (<n>)` or `DISTINCT ON (...)`, and if it
    // is the one of TOP.
    let mut list_paren: Option<(i32, bool)> = None;
    // The first token of the statement, and a top-level SELECT or WITH
    // before.
    let first = skip_whitespace_and_comments(b, 0);
    let mut select_before = false;
    let mut with_before = false;
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        let space = utf8_space_len(b, i);
        if space > 0 {
            i += space;
            continue;
        }
        let before = std::mem::take(&mut prev);
        let word_before = before.word;
        match c {
            _ if is_space(c) => {
                i += 1;
                prev = before;
            }
            b'\'' | b'"' | b'`' => {
                i = skip_quoted(b, i);
                after_operand = true;
            }
            _ if starts_unicode_quote(b, i) => {
                // A string in `‘…’` or a name in `“…”`.
                i = skip_unicode_quoted(b, i);
                after_operand = true;
            }
            _ if starts_line_comment(&b[i..]) => {
                i = skip_line_comment(b, i);
                prev = before;
            }
            _ if b[i..].starts_with(b"/*") => {
                i = skip_block_comment(b, i);
                prev = before;
            }
            b'$' if !is_dollar_word(b, i) => {
                // A heredoc, or a `$` alone.
                i = dollar_token_end(b, i);
                after_operand = true;
            }
            b'(' | b'[' => {
                if c == b'(' && (before.top || before.distinct_on) {
                    list_paren = Some((depth, before.top));
                }
                depth += 1;
                i += 1;
                after_operand = false;
            }
            b')' | b']' => {
                depth -= 1;
                i += 1;
                // After `TOP (<n>)` and `DISTINCT ON (...)` the select list
                // starts.
                after_operand = true;
                if let Some((d, top)) = list_paren
                    && d == depth
                {
                    list_paren = None;
                    after_operand = false;
                    prev.top_count = top;
                }
            }
            b'}' => {
                i += 1;
                after_operand = true;
            }
            b'*' => {
                // After an operand, `*` is the multiplication, and an operand
                // comes next (`2 * format TSV`: the column `format` with the
                // alias `TSV`). Elsewhere it is the asterisk of all columns
                // (`SELECT *`, `t.*`, `count(*)`, `SELECT ALL *`, `SELECT TOP
                // 1 *`, `SELECT DISTINCT ON (a) *`), which ends an operand.
                let asterisk = !after_operand || before.dot;
                i += 1;
                after_operand = asterisk;
            }
            // A word. As in the ClickHouse lexer, `$` is a letter of a word
            // (`f$format`, `$a$b$`).
            _ if is_word_byte(c) || c == b'$' => {
                let j = word_end(b, i);
                // A word after the `.` of a name is a name, also after
                // whitespace or a comment (`t. /* c */ format`). Just after
                // the `.` of a number, the lexer refuses it (`2.format`).
                let after_dot = before.dot || (i > 0 && b[i - 1] == b'.');
                if depth == 0
                    && after_operand
                    && b[i..j].eq_ignore_ascii_case(b"FORMAT")
                    && !after_dot
                    && let Some(found) = f(i, j)
                {
                    return Some(found);
                }
                let word = &sql[i..j];
                after_operand = word_ends_operand(
                    word,
                    WordContext {
                        first: i == first,
                        after_dot,
                        word_before,
                        set_distinct: before.set_distinct,
                        after_pipe: before.pipe,
                        after_operand,
                        select_before,
                        with_before,
                    },
                );
                let is = |k: &str| word.eq_ignore_ascii_case(k);
                let after = |k: &str| word_before.is_some_and(|w| w.eq_ignore_ascii_case(k));
                // The select list starts after `SELECT ALL`, `TOP <n>` and its
                // `WITH TIES` (not the `WITH TIES` of `FETCH` or `LIMIT`): an
                // operand comes next (`SELECT ALL format x`).
                let top_count = before.top && word.as_bytes()[0].is_ascii_digit();
                if (is("ALL") && after("SELECT")) || top_count || (is("TIES") && before.top_with) {
                    after_operand = false;
                }
                prev = Prev {
                    word: Some(word),
                    set_distinct: is("DISTINCT")
                        && word_before.is_some_and(|w| is_one_of(SET_OPERATORS, w)),
                    top: is("TOP")
                        && word_before
                            .is_some_and(|w| is_one_of(&["SELECT", "DISTINCT", "ALL"], w)),
                    distinct_on: is("ON") && after("DISTINCT"),
                    top_count,
                    top_with: is("WITH") && before.top_count,
                    ..Prev::default()
                };
                select_before |= depth == 0 && is("SELECT");
                with_before |= depth == 0 && is("WITH");
                i = j;
            }
            b'.' => {
                // The `.` of a name (`t.*`), not of a number (`2.`).
                i += 1;
                prev.dot = !word_before.is_some_and(|w| w.as_bytes()[0].is_ascii_digit());
            }
            b'|' if b.get(i + 1) == Some(&b'>') => {
                // The pipe of the pipe syntax (`FROM t |> SELECT x`).
                i += 2;
                after_operand = false;
                prev.pipe = true;
            }
            _ if c.is_ascii() => {
                // `,`, `{` and the operators.
                i += 1;
                after_operand = false;
            }
            _ => {
                // A letter of a name that is not ASCII.
                i += 1;
                after_operand = true;
            }
        }
    }
    None
}

/// Where a word of `scan_format_keywords` comes.
struct WordContext<'a> {
    /// The word is the first token of the statement.
    first: bool,
    /// The word follows a `.`.
    after_dot: bool,
    /// The word just before, if the token before is a word.
    word_before: Option<&'a str>,
    /// The word before is the DISTINCT of `UNION DISTINCT`, `EXCEPT
    /// DISTINCT` or `INTERSECT DISTINCT`.
    set_distinct: bool,
    /// The token before is the pipe `|>`.
    after_pipe: bool,
    /// An operand ends before the word.
    after_operand: bool,
    /// A top-level SELECT comes before the word.
    select_before: bool,
    /// A top-level WITH comes before the word.
    with_before: bool,
}

/// Tells if `word` can end an operand, so that the FORMAT clause can follow
/// it.
fn word_ends_operand(word: &str, cx: WordContext<'_>) -> bool {
    // A word after `.` is a name (`db.table`).
    if cx.after_dot {
        return true;
    }
    // The first word of a statement is its keyword (`FROM t SELECT x`,
    // `FROM t`).
    if cx.first || query_start(word, &cx) {
        return false;
    }
    // A word after `AS` is an alias (`SELECT 1 AS not FORMAT TSV`).
    if cx.word_before.is_some_and(|w| w.eq_ignore_ascii_case("AS")) {
        return true;
    }
    let before = |k: &str| cx.word_before.is_some_and(|w| w.eq_ignore_ascii_case(k));
    if !is_one_of(OPERAND_KEYWORDS, word) {
        return true;
    }
    // `a IS [NOT] DISTINCT FROM b`: an operand comes next.
    if before("DISTINCT") && word.eq_ignore_ascii_case("FROM") {
        return false;
    }
    // A keyword after a complete operand, or a keyword that starts an
    // operand: an operand comes next.
    if cx.after_operand || is_one_of(OPERAND_START_KEYWORDS, word) {
        return false;
    }
    if before("NOT") && is_one_of(AFTER_NOT_KEYWORDS, word) {
        return false;
    }
    // Where an operand starts, a keyword that cannot start one is a name
    // (`SELECT 1 AS select, select FORMAT TSV`).
    true
}

/// Tells if `word` is the SELECT or the FROM (of a FROM-first query) that
/// starts a query where an operand cannot end: after EXPLAIN or DESCRIBE
/// (`EXPLAIN SELECT format x`, `DESC FROM format t`), after the DISTINCT of
/// a set operator (`UNION DISTINCT SELECT format x`), after the pipe `|>`
/// (`|> SELECT format x`), and after the AS of `CREATE ... AS SELECT`
/// (`CREATE VIEW v AS FROM format t`). That AS comes before any top-level
/// SELECT or WITH; after them, a word after AS is an alias (`SELECT 1 AS
/// from`, `WITH 1 AS select SELECT select`). Where an operand starts,
/// `select` and `from` are names.
fn query_start(word: &str, cx: &WordContext<'_>) -> bool {
    if !word.eq_ignore_ascii_case("SELECT") && !word.eq_ignore_ascii_case("FROM") {
        return false;
    }
    let before = |k: &str| cx.word_before.is_some_and(|w| w.eq_ignore_ascii_case(k));
    before("EXPLAIN")
        || before("DESC")
        || before("DESCRIBE")
        || cx.set_distinct
        || cx.after_pipe
        || (before("AS") && !cx.select_before && !cx.with_before)
}

/// The set operators, after which `DISTINCT` or `ALL` and a query come.
const SET_OPERATORS: &[&str] = &["UNION", "EXCEPT", "INTERSECT"];

/// Tells if `word` is the name of an output format of the pinned server
/// (`formats.rs`, from `system.formats`). After the word FORMAT, any other
/// word shows that `format` is an identifier: a column
/// (`SELECT format res`), a table (`FROM format t`) or a sort key
/// (`ORDER BY format DESC`). For an input-only format (`FORMAT
/// JSONAsString`) the server gives FORMAT_IS_NOT_SUITABLE_FOR_OUTPUT. Format
/// names are case-insensitive.
pub(crate) fn is_format_name(word: &str) -> bool {
    crate::formats::FORMAT_NAMES
        .binary_search(&word.to_ascii_lowercase().as_str())
        .is_ok()
}

/// Tells if the text from `i` on can follow the FORMAT clause of a query:
/// nothing, a semicolon, or a SETTINGS clause. Otherwise FORMAT is an
/// identifier, as in `SELECT format FROM t`.
fn ends_query(b: &[u8], i: usize) -> bool {
    let k = skip_whitespace_and_comments(b, i);
    if k >= b.len() || b[k] == b';' {
        return true;
    }
    let j = word_end(b, k);
    b[k..j].eq_ignore_ascii_case(b"SETTINGS") && settings_end_query(b, j)
}

/// Tells if the SETTINGS list from `i` on ends the query. The values are not
/// read (a literal, a map, a query parameter, `DEFAULT`, ...): the list ends
/// where a token comes just after a name or a value with no `=`, `,` or
/// operator between them, as in `SETTINGS a = 1 UNION ALL SELECT 2` or
/// `SETTINGS a = 1 SETTINGS b = 2`. The server refuses that text. A literal
/// `x'41'` or `b'01'`, a map (`{'a': 'b'}`) and a query parameter
/// (`{n:Nullable(String)}`) are one token each.
fn settings_end_query(b: &[u8], mut i: usize) -> bool {
    let mut after_token = false;
    loop {
        i = skip_whitespace_and_comments(b, i);
        if i >= b.len() || b[i] == b';' {
            return true;
        }
        let c = b[i];
        let end = match c {
            b'\'' | b'"' | b'`' => skip_quoted(b, i),
            _ if starts_unicode_quote(b, i) => skip_unicode_quoted(b, i),
            b'$' => dollar_token_end(b, i),
            b'(' | b'[' => group_end(b, i),
            b'{' => brace_end(b, i),
            _ if is_word_byte(c) => {
                let j = word_end(b, i);
                if j == i + 1 && matches!(c, b'x' | b'X' | b'b' | b'B') && b.get(j) == Some(&b'\'')
                {
                    skip_quoted(b, j)
                } else {
                    j
                }
            }
            _ => {
                // `=`, `,`, `.`, a sign, or a byte of a name that is not
                // ASCII.
                i += 1;
                after_token = false;
                continue;
            }
        };
        if after_token {
            return false;
        }
        after_token = true;
        i = end;
    }
}

/// Returns the offset after the `}` that closes the `{` at `i`.
fn brace_end(b: &[u8], i: usize) -> usize {
    let mut depth = 0i32;
    let mut k = i;
    while k < b.len() {
        match b[k] {
            b'\'' | b'"' | b'`' => {
                k = skip_quoted(b, k);
                continue;
            }
            b'{' => depth += 1,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    return k + 1;
                }
            }
            _ => {}
        }
        k += 1;
    }
    b.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_format() {
        let cases: &[(&str, &str, &str, bool)] = &[
            ("SELECT 1", "SELECT 1", "TabSeparated", true),
            ("SELECT 1 FORMAT TSV", "SELECT 1 ", "TSV", true),
            (
                "SELECT 1 FORMAT TSVWithNames SETTINGS max_threads = 1",
                "SELECT 1  SETTINGS max_threads = 1",
                "TSVWithNames",
                true,
            ),
            (
                "SELECT 1 FORMAT JSONEachRow",
                "SELECT 1 ",
                "JSONEachRow",
                false,
            ),
            (
                "SELECT 'FORMAT JSON'",
                "SELECT 'FORMAT JSON'",
                "TabSeparated",
                true,
            ),
            (
                "SELECT * FROM (SELECT 1 FORMAT JSON)",
                "SELECT * FROM (SELECT 1 FORMAT JSON)",
                "TabSeparated",
                true,
            ),
            (
                "SELECT t.format FROM t",
                "SELECT t.format FROM t",
                "TabSeparated",
                true,
            ),
            ("SELECT 1 FORMAT null", "SELECT 1 ", "null", true),
            ("SELECT 1 FORMAT TSVRaw", "SELECT 1 ", "TSVRaw", true),
            ("SELECT 1 FORMAT `Null`;", "SELECT 1 ;", "Null", true),
            // FORMAT as an identifier, not the clause.
            (
                "SELECT format FROM t",
                "SELECT format FROM t",
                "TabSeparated",
                true,
            ),
            (
                "SELECT x AS format FROM t WHERE format = 1",
                "SELECT x AS format FROM t WHERE format = 1",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 AS format FROM numbers(1)",
                "SELECT 1 AS format FROM numbers(1)",
                "TabSeparated",
                true,
            ),
            (
                "SELECT format FROM (SELECT 1 AS format)",
                "SELECT format FROM (SELECT 1 AS format)",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 AS format",
                "SELECT 1 AS format",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 AS format ORDER BY format DESC",
                "SELECT 1 AS format ORDER BY format DESC",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 AS format ORDER BY format ASC",
                "SELECT 1 AS format ORDER BY format ASC",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 AS format ORDER BY format DESC FORMAT TSV",
                "SELECT 1 AS format ORDER BY format DESC ",
                "TSV",
                true,
            ),
            (
                "SELECT 1 FORMAT TSV -- c\n;",
                "SELECT 1  -- c\n;",
                "TSV",
                true,
            ),
            // `format` where an operand starts is an identifier: the column
            // `format` with the implicit alias `result`.
            (
                "WITH 17 AS format SELECT format result",
                "WITH 17 AS format SELECT format result",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 AS x, format result FROM t",
                "SELECT 1 AS x, format result FROM t",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 2 + format result",
                "SELECT 2 + format result",
                "TabSeparated",
                true,
            ),
            (
                "WITH 17 AS format SELECT format result FORMAT TSVWithNames",
                "WITH 17 AS format SELECT format result ",
                "TSVWithNames",
                true,
            ),
            // The FORMAT clause after a name, a literal, `)`, `}` and `*`.
            ("SELECT * FORMAT TSV", "SELECT * ", "TSV", true),
            ("SELECT 'a' FORMAT TSV", "SELECT 'a' ", "TSV", true),
            (
                "SELECT {p:UInt8} FORMAT TSV",
                "SELECT {p:UInt8} ",
                "TSV",
                true,
            ),
            (
                "SELECT format('{}', 'a') FORMAT TSV",
                "SELECT format('{}', 'a') ",
                "TSV",
                true,
            ),
            (
                "SELECT 1\u{00A0}FORMAT\u{3000}TSV",
                "SELECT 1\u{00A0}",
                "TSV",
                true,
            ),
            // Forms of upstream tests (01460, 01532, 01600, 01702, 03145).
            (
                "SELECT 1 AS $a$b$ FORMAT TSVWithNames",
                "SELECT 1 AS $a$b$ ",
                "TSVWithNames",
                true,
            ),
            (
                "SELECT 1 FROM t ORDER BY table\nFORMAT Vertical",
                "SELECT 1 FROM t ORDER BY table\n",
                "Vertical",
                false,
            ),
            (
                "SELECT 1 SETTINGS x=2. format Null",
                "SELECT 1 SETTINGS x=2. ",
                "Null",
                true,
            ),
            (
                "SHOW CREATE TABLE db.table FORMAT Null",
                "SHOW CREATE TABLE db.table ",
                "Null",
                true,
            ),
            (
                "SELECT ‘a\\’ AS “b\\” FORMAT Vertical",
                "SELECT ‘a\\’ AS “b\\” ",
                "Vertical",
                false,
            ),
            // A quoted name with no space after FORMAT.
            (
                "SELECT 6 FORMAT`TSVWithNames`",
                "SELECT 6 ",
                "TSVWithNames",
                true,
            ),
            ("SELECT 6 FORMAT\"TSV\";", "SELECT 6 ;", "TSV", true),
            (
                "BACKUP TABLE t TO Null FORMAT Null;",
                "BACKUP TABLE t TO Null ;",
                "Null",
                true,
            ),
            // A keyword as an alias or a name ends an operand.
            (
                "SELECT 1 AS div FORMAT TSVWithNames",
                "SELECT 1 AS div ",
                "TSVWithNames",
                true,
            ),
            ("SELECT 1 AS on FORMAT TSV", "SELECT 1 AS on ", "TSV", true),
            (
                "SELECT number AS mod FROM numbers(1) ORDER BY mod FORMAT TSV",
                "SELECT number AS mod FROM numbers(1) ORDER BY mod ",
                "TSV",
                true,
            ),
            (
                "SELECT 1 AS like, like FORMAT TSV",
                "SELECT 1 AS like, like ",
                "TSV",
                true,
            ),
            // An alias that can also start an operand.
            (
                "SELECT 1 AS not FORMAT TSV",
                "SELECT 1 AS not ",
                "TSV",
                true,
            ),
            (
                "SELECT 3 AS distinct FORMAT TSV",
                "SELECT 3 AS distinct ",
                "TSV",
                true,
            ),
            // An alias named `select` after the SELECT of the query.
            (
                "SELECT 1 AS select FORMAT TSV",
                "SELECT 1 AS select ",
                "TSV",
                true,
            ),
            (
                "EXPLAIN SYNTAX CREATE TABLE t ENGINE = Memory AS SELECT 1 AS select FORMAT TSV",
                "EXPLAIN SYNTAX CREATE TABLE t ENGINE = Memory AS SELECT 1 AS select ",
                "TSV",
                true,
            ),
            // The first word of a statement is a keyword.
            ("FROM format t", "FROM format t", "TabSeparated", true),
            (
                "FROM format t SELECT t.x FORMAT TSV",
                "FROM format t SELECT t.x ",
                "TSV",
                true,
            ),
            (
                "EXPLAIN FROM format t",
                "EXPLAIN FROM format t",
                "TabSeparated",
                true,
            ),
            (
                "DESC FROM format t",
                "DESC FROM format t",
                "TabSeparated",
                true,
            ),
            // EXPLAIN with no statement: the server gives SYNTAX_ERROR.
            (
                "EXPLAIN FORMAT JSON",
                "EXPLAIN FORMAT JSON",
                "TabSeparated",
                true,
            ),
            // A format name in Unicode quotes; an empty quoted name is not a
            // format name (the server gives SYNTAX_ERROR).
            (
                "SELECT 1 FORMAT “”",
                "SELECT 1 FORMAT “”",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 FORMAT ``",
                "SELECT 1 FORMAT ``",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 FORMAT “TSVWithNames”",
                "SELECT 1 ",
                "TSVWithNames",
                true,
            ),
            // FORMAT as an identifier after `AS SELECT` and `DISTINCT FROM`.
            (
                "EXPLAIN SYNTAX CREATE TABLE t ENGINE = Memory AS SELECT format res",
                "EXPLAIN SYNTAX CREATE TABLE t ENGINE = Memory AS SELECT format res",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 AS format, 1 IS NOT DISTINCT FROM format res",
                "SELECT 1 AS format, 1 IS NOT DISTINCT FROM format res",
                "TabSeparated",
                true,
            ),
            // A keyword after NOT, and FORMAT in Unicode quotes.
            (
                "SELECT 'a' NOT LIKE format x",
                "SELECT 'a' NOT LIKE format x",
                "TabSeparated",
                true,
            ),
            (
                "SELECT ‘FORMAT TSV;’",
                "SELECT ‘FORMAT TSV;’",
                "TabSeparated",
                true,
            ),
            // `select` and `from` where an operand starts are names.
            (
                "SELECT 1 AS select, select FORMAT TSV",
                "SELECT 1 AS select, select ",
                "TSV",
                true,
            ),
            (
                "WITH 1 AS select SELECT select FORMAT TSV",
                "WITH 1 AS select SELECT select ",
                "TSV",
                true,
            ),
            (
                "SELECT 1 AS from FORMAT TSV",
                "SELECT 1 AS from ",
                "TSV",
                true,
            ),
            (
                "WITH 1 AS from SELECT from FORMAT TSV",
                "WITH 1 AS from SELECT from ",
                "TSV",
                true,
            ),
            // SELECT and FROM that start a query: `format` after them is a
            // name, also before a format name.
            (
                "EXPLAIN SELECT format TSV",
                "EXPLAIN SELECT format TSV",
                "TabSeparated",
                true,
            ),
            (
                "DESCRIBE FROM format t",
                "DESCRIBE FROM format t",
                "TabSeparated",
                true,
            ),
            (
                "DESCRIBE FROM format TSV",
                "DESCRIBE FROM format TSV",
                "TabSeparated",
                true,
            ),
            (
                "EXPLAIN AST CREATE VIEW v AS FROM format TSV",
                "EXPLAIN AST CREATE VIEW v AS FROM format TSV",
                "TabSeparated",
                true,
            ),
            // A word after FORMAT that is not a format name: `format` is a
            // name (a table `select`, a table `format`, an alias `format`).
            (
                "EXPLAIN SYNTAX CREATE TABLE select ENGINE = Memory AS SELECT format res",
                "EXPLAIN SYNTAX CREATE TABLE select ENGINE = Memory AS SELECT format res",
                "TabSeparated",
                true,
            ),
            (
                "EXPLAIN AST CREATE TABLE v ENGINE = Memory AS FROM format t",
                "EXPLAIN AST CREATE TABLE v ENGINE = Memory AS FROM format t",
                "TabSeparated",
                true,
            ),
            (
                "EXISTS FROM format t",
                "EXISTS FROM format t",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 FORMAT NoSuchFormat",
                "SELECT 1 FORMAT NoSuchFormat",
                "TabSeparated",
                true,
            ),
            // SELECT after the DISTINCT of a set operator and after the pipe
            // starts a query.
            (
                "WITH 2 AS format SELECT 1 UNION DISTINCT SELECT format TSV",
                "WITH 2 AS format SELECT 1 UNION DISTINCT SELECT format TSV",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 INTERSECT DISTINCT SELECT format TSVWithNames",
                "SELECT 1 INTERSECT DISTINCT SELECT format TSVWithNames",
                "TabSeparated",
                true,
            ),
            (
                "FROM (SELECT 1 AS format) |> SELECT format TSV",
                "FROM (SELECT 1 AS format) |> SELECT format TSV",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 UNION DISTINCT SELECT 1 FORMAT TSVWithNames",
                "SELECT 1 UNION DISTINCT SELECT 1 ",
                "TSVWithNames",
                true,
            ),
            // An input-only format is not an output format name: the server
            // gives FORMAT_IS_NOT_SUITABLE_FOR_OUTPUT.
            (
                "SELECT 1 FORMAT JSONAsString",
                "SELECT 1 FORMAT JSONAsString",
                "TabSeparated",
                true,
            ),
            // After an operand, `*` is the multiplication, and `format`
            // after it is a name; elsewhere `*` is the asterisk.
            (
                "WITH 3 AS format SELECT 2 * format TSV",
                "WITH 3 AS format SELECT 2 * format TSV",
                "TabSeparated",
                true,
            ),
            ("SELECT 2 * 3 FORMAT TSV", "SELECT 2 * 3 ", "TSV", true),
            ("SELECT ALL * FORMAT TSV", "SELECT ALL * ", "TSV", true),
            (
                "SELECT DISTINCT * FORMAT TSV",
                "SELECT DISTINCT * ",
                "TSV",
                true,
            ),
            ("SELECT one.* FORMAT TSV", "SELECT one.* ", "TSV", true),
            ("SELECT TOP 1 * FORMAT TSV", "SELECT TOP 1 * ", "TSV", true),
            (
                "SELECT TOP (1) WITH TIES * FORMAT TSV",
                "SELECT TOP (1) WITH TIES * ",
                "TSV",
                true,
            ),
            // The `WITH TIES` of FETCH and LIMIT ends the query (02790).
            (
                "SELECT 1 ORDER BY 1 FETCH FIRST 5 ROWS WITH TIES FORMAT TSV",
                "SELECT 1 ORDER BY 1 FETCH FIRST 5 ROWS WITH TIES ",
                "TSV",
                true,
            ),
            (
                "SELECT 1 ORDER BY 1 LIMIT 1 WITH TIES FORMAT TSV",
                "SELECT 1 ORDER BY 1 LIMIT 1 WITH TIES ",
                "TSV",
                true,
            ),
            // Where the select list starts, `format` is a name.
            (
                "WITH 7 AS format SELECT ALL format TSV",
                "WITH 7 AS format SELECT ALL format TSV",
                "TabSeparated",
                true,
            ),
            (
                "WITH 7 AS format SELECT TOP 1 format TSV",
                "WITH 7 AS format SELECT TOP 1 format TSV",
                "TabSeparated",
                true,
            ),
            (
                "WITH 7 AS format SELECT TOP (1) format TSV",
                "WITH 7 AS format SELECT TOP (1) format TSV",
                "TabSeparated",
                true,
            ),
            (
                "WITH 7 AS format SELECT DISTINCT ON (1) format TSV",
                "WITH 7 AS format SELECT DISTINCT ON (1) format TSV",
                "TabSeparated",
                true,
            ),
            // LIMIT and OFFSET are keywords after an operand, and names
            // where an operand starts.
            (
                "SELECT number FROM numbers(3) ORDER BY number LIMIT 1 OFFSET 1 FORMAT TSV",
                "SELECT number FROM numbers(3) ORDER BY number LIMIT 1 OFFSET 1 ",
                "TSV",
                true,
            ),
            (
                "WITH 1 AS offset SELECT offset FORMAT TSV",
                "WITH 1 AS offset SELECT offset ",
                "TSV",
                true,
            ),
            (
                "SELECT 1 offset FORMAT TSV",
                "SELECT 1 offset FORMAT TSV",
                "TabSeparated",
                true,
            ),
            (
                "SELECT TOP (1) * FORMAT TSV",
                "SELECT TOP (1) * ",
                "TSV",
                true,
            ),
            (
                "SELECT TOP 1 WITH TIES * FORMAT TSV",
                "SELECT TOP 1 WITH TIES * ",
                "TSV",
                true,
            ),
            (
                "SELECT DISTINCT TOP 1 * FORMAT TSV",
                "SELECT DISTINCT TOP 1 * ",
                "TSV",
                true,
            ),
            (
                "SELECT DISTINCT ON (dummy) * FORMAT TSV",
                "SELECT DISTINCT ON (dummy) * ",
                "TSV",
                true,
            ),
            (
                "WITH 1 AS one SELECT count(*) * one FORMAT TSV",
                "WITH 1 AS one SELECT count(*) * one ",
                "TSV",
                true,
            ),
            // `$` is a letter of a word.
            (
                "SELECT 6 AS f$format TSV",
                "SELECT 6 AS f$format TSV",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 6 AS f$format FORMAT TSV",
                "SELECT 6 AS f$format ",
                "TSV",
                true,
            ),
            (
                "SELECT 1 AS $format FORMAT TSV",
                "SELECT 1 AS $format ",
                "TSV",
                true,
            ),
            // The escapes of a quoted name.
            (
                "SELECT 1 FORMAT `T\\x53VWithNames`",
                "SELECT 1 ",
                "TSVWithNames",
                true,
            ),
            ("SELECT 1 FORMAT \"T\\x53V\"", "SELECT 1 ", "TSV", true),
            // Format names are case-insensitive.
            ("SELECT 1 FORMAT tsv", "SELECT 1 ", "tsv", true),
            (
                "SELECT 1 FORMAT jsoneachrow",
                "SELECT 1 ",
                "jsoneachrow",
                false,
            ),
            // Two clauses, or a clause after SETTINGS: the server gives
            // SYNTAX_ERROR for the text as it is.
            (
                "SELECT 99 FORMAT Native FORMAT TSV",
                "SELECT 99 FORMAT Native FORMAT TSV",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 FORMAT TSV SETTINGS max_threads = 1 FORMAT TSV",
                "SELECT 1 FORMAT TSV SETTINGS max_threads = 1 FORMAT TSV",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 FORMAT Native FORMAT TSV SETTINGS max_threads = 1",
                "SELECT 1 FORMAT Native FORMAT TSV SETTINGS max_threads = 1",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 FORMAT TSV SETTINGS max_threads = 1 UNION ALL SELECT 2",
                "SELECT 1 FORMAT TSV SETTINGS max_threads = 1 UNION ALL SELECT 2",
                "TabSeparated",
                true,
            ),
            (
                "SELECT 1 FORMAT TSV SETTINGS max_threads = 1 SETTINGS max_threads = 2",
                "SELECT 1 FORMAT TSV SETTINGS max_threads = 1 SETTINGS max_threads = 2",
                "TabSeparated",
                true,
            ),
            // The values of a SETTINGS list after the clause.
            (
                "SELECT 1 FORMAT TSV SETTINGS a = -1.5e3, b = {'t': 'x = 1'}, c = $$a b$$, d = DEFAULT -- c",
                "SELECT 1  SETTINGS a = -1.5e3, b = {'t': 'x = 1'}, c = $$a b$$, d = DEFAULT -- c",
                "TSV",
                true,
            ),
            (
                "SELECT 1 FORMAT TSV SETTINGS a = x'41', b = B'01000001', c = ‘a’, d = {n:LowCardinality(String)};",
                "SELECT 1  SETTINGS a = x'41', b = B'01000001', c = ‘a’, d = {n:LowCardinality(String)};",
                "TSV",
                true,
            ),
            (
                "SELECT 1 FORMAT TSV SETTINGS log_comment = x'41' x'41'",
                "SELECT 1 FORMAT TSV SETTINGS log_comment = x'41' x'41'",
                "TabSeparated",
                true,
            ),
            // `EXPLAIN AST` keeps the clause of the explained query: the last
            // clause is the one of the statement, one more for each level.
            (
                "EXPLAIN AST SELECT 1 FORMAT TSV FORMAT TSV",
                "EXPLAIN AST SELECT 1 FORMAT TSV ",
                "TSV",
                true,
            ),
            (
                "EXPLAIN AST SELECT 1 SETTINGS max_threads=1 FORMAT TSV SETTINGS max_threads=2 FORMAT TSVRaw SETTINGS max_threads=3",
                "EXPLAIN AST SELECT 1 SETTINGS max_threads=1 FORMAT TSV SETTINGS max_threads=2  SETTINGS max_threads=3",
                "TSVRaw",
                true,
            ),
            (
                "EXPLAIN AST optimize = 0 EXPLAIN AST SELECT 1 FORMAT TSV FORMAT TSV FORMAT TSV",
                "EXPLAIN AST optimize = 0 EXPLAIN AST SELECT 1 FORMAT TSV FORMAT TSV ",
                "TSV",
                true,
            ),
            (
                "EXPLAIN AST SELECT 1 FORMAT TSV FORMAT TSV FORMAT TSV",
                "EXPLAIN AST SELECT 1 FORMAT TSV FORMAT TSV FORMAT TSV",
                "TabSeparated",
                true,
            ),
            (
                "EXPLAIN SYNTAX SELECT 1 FORMAT TSV FORMAT TSV",
                "EXPLAIN SYNTAX SELECT 1 FORMAT TSV FORMAT TSV",
                "TabSeparated",
                true,
            ),
            // An EXPLAIN of an INSERT, of any kind: the INSERT keeps its
            // FORMAT, and the last clause is the one of the EXPLAIN.
            (
                "EXPLAIN SYNTAX INSERT INTO t SELECT * FROM input('s String') FORMAT TSV FORMAT TSV",
                "EXPLAIN SYNTAX INSERT INTO t SELECT * FROM input('s String') FORMAT TSV ",
                "TSV",
                true,
            ),
            (
                "EXPLAIN SYNTAX WITH 1 AS x INSERT INTO t FORMAT TSV FORMAT TSV",
                "EXPLAIN SYNTAX WITH 1 AS x INSERT INTO t FORMAT TSV ",
                "TSV",
                true,
            ),
            (
                "EXPLAIN AST EXPLAIN SYNTAX INSERT INTO t FORMAT TSV FORMAT TSV FORMAT TSV",
                "EXPLAIN AST EXPLAIN SYNTAX INSERT INTO t FORMAT TSV FORMAT TSV ",
                "TSV",
                true,
            ),
            (
                "EXPLAIN PLAN json = 1 INSERT INTO t SELECT 'a' FORMAT TSV FORMAT TSV",
                "EXPLAIN PLAN json = 1 INSERT INTO t SELECT 'a' FORMAT TSV ",
                "TSV",
                true,
            ),
            // After the `.` of a name, also after whitespace or a comment,
            // `format` is a name. After the number `2.` and a space, it is the
            // clause; just after the `.`, the lexer refuses the number.
            (
                "FROM (SELECT 7 AS format) AS t SELECT t. /* gap */ format TSV",
                "FROM (SELECT 7 AS format) AS t SELECT t. /* gap */ format TSV",
                "TabSeparated",
                true,
            ),
            (
                "SELECT t.\n  format FORMAT TSV",
                "SELECT t.\n  format ",
                "TSV",
                true,
            ),
            ("SELECT 2. format TSV", "SELECT 2. ", "TSV", true),
            (
                "SELECT 2.format TSV",
                "SELECT 2.format TSV",
                "TabSeparated",
                true,
            ),
        ];
        for (input, sql, name, supported) in cases {
            let (got_sql, f) = split_output_format(input);
            assert_eq!(got_sql, *sql, "{input}");
            assert_eq!(f.name, *name, "{input}");
            assert_eq!(f.supported, *supported, "{input}");
        }
    }

    #[test]
    fn format_names() {
        // `is_format_name` does a binary search.
        let names = crate::formats::FORMAT_NAMES;
        assert!(names.windows(2).all(|w| w[0] < w[1]));
        assert!(names.iter().all(|n| *n == n.to_ascii_lowercase()));
        for name in [
            "TSV",
            "TabSeparatedRawWithNames",
            "Null",
            "Native",
            "Vertical",
        ] {
            assert!(is_format_name(name), "{name}");
        }
        for word in ["res", "t", "DESC", "SETTINGS", "JSONAsString", "Regexp", ""] {
            assert!(!is_format_name(word), "{word}");
        }
    }

    #[test]
    fn format_flags() {
        let f = OutputFormat::new("TSVRawWithNamesAndTypes");
        assert!(f.supported && f.raw && f.names && f.types && !f.discard);
        assert!(OutputFormat::new("Null").discard);
        assert!(!OutputFormat::new("CSV").supported);
    }

    #[test]
    fn result_statements() {
        assert!(returns_rows("SELECT 1"));
        assert!(returns_rows("(SELECT 1) UNION ALL (SELECT 2)"));
        assert!(returns_rows("with 1 as x select x"));
        assert!(returns_rows("KILL MUTATION WHERE table = 't'"));
        assert!(returns_rows("kill query where query_id = 'x' sync"));
        assert!(returns_rows("// c\nSELECT 1"));
        assert!(returns_rows("BACKUP TABLE system.one TO Null"));
        assert!(returns_rows("restore TABLE t FROM Memory('b')"));
        assert!(!returns_rows("INSERT INTO t VALUES (1)"));
        assert!(!returns_rows("WITH 1 AS x INSERT INTO t VALUES (1)"));
        assert!(returns_rows("WITH 1 AS insert SELECT insert"));
        assert!(!returns_rows("CREATE TABLE t (x UInt8) ENGINE = Memory"));
    }
}

//! The output formats that the shim can write, and the `FORMAT` clause of a
//! query.

use crate::split::{
    heredoc_end, is_space, is_word_byte, leading_keyword, skip_block_comment, skip_line_comment,
    skip_quoted, skip_unicode_quoted, skip_whitespace_and_comments, starts_line_comment,
    starts_unicode_quote, unicode_unquoted, utf8_space_len,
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
    /// The `Null` format: the values are read, but not written.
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
    RESULT_KEYWORDS.contains(&k.as_str())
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
/// Words that are often column names (`table`, `offset`) are not here: in
/// `ORDER BY table FORMAT Vertical` the word ends an operand.
const OPERAND_KEYWORDS: &[&str] = &[
    "SELECT", "DISTINCT", "FROM", "JOIN", "WHERE", "PREWHERE", "HAVING", "QUALIFY", "BY", "ON",
    "USING", "AND", "OR", "NOT", "IN", "LIKE", "ILIKE", "BETWEEN", "AS", "WHEN", "THEN", "ELSE",
    "CASE", "DIV", "MOD", "REGEXP",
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

/// Returns the position of a top-level `FORMAT <name>` clause.
fn find_format_clause(sql: &str) -> Option<(usize, usize, String)> {
    let b = sql.as_bytes();
    let mut depth = 0i32;
    // Tells if the token before can end an operand (a name, a literal, `)`,
    // `*`), after which the FORMAT clause can come. After `SELECT`, `,` or an
    // operator, an operand starts, so `format` there is an identifier. A `.`
    // does not change it (`t.x`, the number `2.`).
    let mut after_operand = false;
    // The word before, when the token before is a word, and if that word is
    // the DISTINCT of `UNION DISTINCT` (or EXCEPT, INTERSECT).
    let mut prev_word: Option<&str> = None;
    let mut prev_set_distinct = false;
    // The token before is the pipe `|>`.
    let mut prev_pipe = false;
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
        let word_before = prev_word.take();
        let set_distinct = std::mem::take(&mut prev_set_distinct);
        let after_pipe = std::mem::take(&mut prev_pipe);
        match c {
            _ if is_space(c) => {
                i += 1;
                prev_word = word_before;
                prev_set_distinct = set_distinct;
                prev_pipe = after_pipe;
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
                prev_word = word_before;
                prev_set_distinct = set_distinct;
                prev_pipe = after_pipe;
            }
            _ if b[i..].starts_with(b"/*") => {
                i = skip_block_comment(b, i);
                prev_word = word_before;
                prev_set_distinct = set_distinct;
                prev_pipe = after_pipe;
            }
            b'$' => {
                // A heredoc, or a `$` in a name (`$alias$name$`).
                i = heredoc_end(b, i).unwrap_or(i + 1);
                after_operand = true;
            }
            b'(' | b'[' => {
                depth += 1;
                i += 1;
                after_operand = false;
            }
            b')' | b']' => {
                depth -= 1;
                i += 1;
                after_operand = true;
            }
            b'}' | b'*' => {
                i += 1;
                after_operand = true;
            }
            _ if is_word_byte(c) => {
                let mut j = i;
                while j < b.len() && is_word_byte(b[j]) {
                    j += 1;
                }
                if depth == 0
                    && after_operand
                    && b[i..j].eq_ignore_ascii_case(b"FORMAT")
                    && (i == 0 || b[i - 1] != b'.')
                    // `ORDER BY format DESC` and `FROM format t` end the query
                    // too: a word after FORMAT that is not a format name shows
                    // an identifier named `format`.
                    && let Some((m, name)) = format_name(sql, j)
                    && is_format_name(&name)
                    && ends_query(b, m)
                {
                    return Some((i, m, name));
                }
                let word = &sql[i..j];
                after_operand = word_ends_operand(
                    word,
                    WordContext {
                        first: i == first,
                        after_dot: i > 0 && b[i - 1] == b'.',
                        word_before,
                        set_distinct,
                        after_pipe,
                        after_operand,
                        select_before,
                        with_before,
                    },
                );
                prev_set_distinct = word.eq_ignore_ascii_case("DISTINCT")
                    && word_before.is_some_and(|w| is_one_of(SET_OPERATORS, w));
                select_before |= depth == 0 && word.eq_ignore_ascii_case("SELECT");
                with_before |= depth == 0 && word.eq_ignore_ascii_case("WITH");
                prev_word = Some(word);
                i = j;
            }
            b'.' => i += 1,
            b'|' if b.get(i + 1) == Some(&b'>') => {
                // The pipe of the pipe syntax (`FROM t |> SELECT x`).
                i += 2;
                after_operand = false;
                prev_pipe = true;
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

fn is_one_of(list: &[&str], word: &str) -> bool {
    list.iter().any(|k| k.eq_ignore_ascii_case(word))
}

/// Where a word of `find_format_clause` comes.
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
/// JSONAsString`) the server gives the error of clickhouse-client. Format
/// names are case-insensitive.
pub(crate) fn is_format_name(word: &str) -> bool {
    crate::formats::FORMAT_NAMES
        .binary_search(&word.to_ascii_lowercase().as_str())
        .is_ok()
}

/// Reads the format name after the FORMAT keyword that ends at `j`. Returns
/// the end of the name and the name.
fn format_name(sql: &str, j: usize) -> Option<(usize, String)> {
    let b = sql.as_bytes();
    let k = skip_whitespace_and_comments(b, j);
    if k >= b.len() {
        return None;
    }
    if b[k] == b'`' || b[k] == b'"' {
        // A quoted format name: FORMAT `Null`, also with no space before it
        // (FORMAT`Null`).
        let m = skip_quoted(b, k);
        return unquote_identifier(&sql[k..m])
            .filter(|name| !name.is_empty())
            .map(|name| (m, name));
    }
    if starts_unicode_quote(b, k) {
        // FORMAT “Null”: a name in Unicode quotes.
        let m = skip_unicode_quoted(b, k);
        return unicode_unquoted(&sql[k..m], true)
            .filter(|name| !name.is_empty())
            .map(|name| (m, name.to_owned()));
    }
    let mut m = k;
    while m < b.len() && is_word_byte(b[m]) {
        m += 1;
    }
    if m == k {
        return None;
    }
    Some((m, sql[k..m].to_owned()))
}

/// Tells if the text from `i` on can follow the FORMAT clause of a query:
/// nothing, a semicolon, or a SETTINGS clause. Otherwise FORMAT is an
/// identifier, as in `SELECT format FROM t`.
fn ends_query(b: &[u8], i: usize) -> bool {
    let k = skip_whitespace_and_comments(b, i);
    if k >= b.len() || b[k] == b';' {
        return true;
    }
    let mut m = k;
    while m < b.len() && is_word_byte(b[m]) {
        m += 1;
    }
    b[k..m].eq_ignore_ascii_case(b"SETTINGS")
}

/// Removes the quotes of a quoted identifier (`` `a b` `` or `"a b"`).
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
        if c == b'\\' && i + 1 < inner.len() {
            i += 1;
            out.push(inner[i]);
        } else if c == q && i + 1 < inner.len() && inner[i + 1] == q {
            i += 1;
            out.push(q);
        } else {
            out.push(c);
        }
        i += 1;
    }
    String::from_utf8(out).ok()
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
            // Format names are case-insensitive.
            ("SELECT 1 FORMAT tsv", "SELECT 1 ", "tsv", true),
            (
                "SELECT 1 FORMAT jsoneachrow",
                "SELECT 1 ",
                "jsoneachrow",
                false,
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
        assert!(!returns_rows("CREATE TABLE t (x UInt8) ENGINE = Memory"));
    }
}

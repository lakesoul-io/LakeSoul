// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Expression subqueries whose set operation starts with a parenthesized query.

use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Location, Token, Tokenizer};

/// Each candidate costs one parse; a statement with more is left alone.
const MAX_CANDIDATES: usize = 32;

/// Rewrite `((SELECT 2) UNION SELECT 2)` to
/// `(SELECT * FROM ((SELECT 2) UNION SELECT 2))` where an expression needs it.
///
/// In an expression, sqlparser takes `(` for a subquery only when `SELECT` or
/// `WITH` follows at once. A set operation whose first operand is itself
/// parenthesized is read as an expression and fails at `UNION`, `INTERSECT` or
/// `EXCEPT`. Selecting everything from the set operation keeps its column name,
/// type and rows, and any trailing `ORDER BY` or `LIMIT`.
///
/// Only SQL that does not parse is touched, only the wrappers it needs to parse
/// are kept, and the rest of the text is copied unchanged. Returns `None` when
/// nothing changed or the SQL still does not parse (the planner reports the
/// syntax error).
pub fn rewrite_scalar_set_operations(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    if !["union", "intersect", "except"]
        .iter()
        .any(|operator| lower.contains(operator))
    {
        return None;
    }
    let mut wrapped = parenthesized_set_operations(sql)?;
    if wrapped.is_empty()
        || wrapped.len() > MAX_CANDIDATES
        || parses(sql)
        || !parses(&wrap(sql, &wrapped))
    {
        return None;
    }
    // Outermost first: inside a wrapper the parser expects a query, so the set
    // operations nested in its operands parse without one.
    let mut index = 0;
    while index < wrapped.len() {
        let candidate = wrapped.remove(index);
        if !parses(&wrap(sql, &wrapped)) {
            wrapped.insert(index, candidate);
            index += 1;
        }
    }
    Some(wrap(sql, &wrapped))
}

fn parses(sql: &str) -> bool {
    Parser::parse_sql(&PostgreSqlDialect {}, sql).is_ok()
}

/// The byte range between a pair of parentheses.
type Inside = (usize, usize);

fn wrap(sql: &str, queries: &[Inside]) -> String {
    let mut insertions: Vec<(usize, &str)> = queries
        .iter()
        .flat_map(|(start, end)| [(*start, "SELECT * FROM ("), (*end, ")")])
        .collect();
    insertions.sort_unstable_by_key(|(offset, _)| *offset);
    let mut wrapped = String::with_capacity(sql.len() + 16 * queries.len());
    let mut copied = 0;
    for (offset, text) in insertions {
        wrapped.push_str(&sql[copied..offset]);
        wrapped.push_str(text);
        copied = offset;
    }
    wrapped.push_str(&sql[copied..]);
    wrapped
}

/// Parentheses containing `(...) UNION|INTERSECT|EXCEPT ...`, in text order.
///
/// `None` for SQL that does not tokenize or has unbalanced parentheses.
fn parenthesized_set_operations(sql: &str) -> Option<Vec<Inside>> {
    let (tokens, offsets) = significant_tokens(sql)?;
    let closing = matching_parentheses(&tokens)?;
    let queries = (0..tokens.len()).filter_map(|open| {
        let close = closing[open]?;
        let operand_close = (*closing.get(open + 1)?)?;
        if !is_set_operator(tokens.get(operand_close + 1)?) {
            return None;
        }
        let (open, close) = subquery_parentheses(&tokens, &closing, open, close);
        Some((offsets[open] + 1, offsets[close]))
    });
    Some(queries.collect())
}

/// The tokens other than whitespace and comments, with their byte offsets.
fn significant_tokens(sql: &str) -> Option<(Vec<Token>, Vec<usize>)> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize_with_location()
        .ok()?;
    let mut characters = sql.char_indices();
    let mut location = Location { line: 1, column: 1 };
    let mut significant = Vec::new();
    let mut offsets = Vec::new();
    for token in tokens {
        if matches!(token.token, Token::Whitespace(_) | Token::EOF) {
            continue;
        }
        // The tokenizer counts characters and starts a line after each `\n`.
        while location < token.span.start {
            if characters.next()?.1 == '\n' {
                location.line += 1;
                location.column = 1;
            } else {
                location.column += 1;
            }
        }
        offsets.push(characters.offset());
        significant.push(token.token);
    }
    Some((significant, offsets))
}

/// For the index of each `(`, the index of its `)`.
fn matching_parentheses(tokens: &[Token]) -> Option<Vec<Option<usize>>> {
    let mut closing = vec![None; tokens.len()];
    let mut open = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        match token {
            Token::LParen => open.push(index),
            Token::RParen => closing[open.pop()?] = Some(index),
            _ => {}
        }
    }
    open.is_empty().then_some(closing)
}

fn keyword(token: &Token) -> Keyword {
    match token {
        Token::Word(word) => word.keyword,
        _ => Keyword::NoKeyword,
    }
}

fn is_set_operator(token: &Token) -> bool {
    matches!(
        keyword(token),
        Keyword::UNION | Keyword::INTERSECT | Keyword::EXCEPT
    )
}

/// The parentheses that delimit the subquery starting at `open`.
///
/// Extra parentheses around a subquery mean nothing in PostgreSQL, so
/// `x = ANY (((SELECT 1) UNION SELECT 2))` compares with every row. Wrapping the
/// innermost pair would make its operand a scalar subquery.
fn subquery_parentheses(
    tokens: &[Token],
    closing: &[Option<usize>],
    open: usize,
    close: usize,
) -> (usize, usize) {
    let (mut outer_open, mut outer_close) = (open, close);
    while outer_open > 0 && closing[outer_open - 1] == Some(outer_close + 1) {
        outer_open -= 1;
        outer_close += 1;
    }
    let takes_a_query = outer_open > 0
        && matches!(
            keyword(&tokens[outer_open - 1]),
            Keyword::ANY | Keyword::SOME | Keyword::ALL
        );
    if takes_a_query {
        (outer_open, outer_close)
    } else {
        (open, close)
    }
}

#[cfg(test)]
mod tests {
    use super::rewrite_scalar_set_operations;

    #[test]
    fn expression_subqueries_are_wrapped() {
        for (sql, expected) in [
            (
                "SELECT ((SELECT 2) UNION SELECT 2);",
                "SELECT (SELECT * FROM ((SELECT 2) UNION SELECT 2));",
            ),
            (
                "SELECT (((SELECT 2)) UNION SELECT 2);",
                "SELECT (SELECT * FROM (((SELECT 2)) UNION SELECT 2));",
            ),
            (
                "SELECT 1 + ((SELECT a FROM t) EXCEPT (SELECT 2) ORDER BY 1 LIMIT 1) AS x",
                "SELECT 1 + (SELECT * FROM ((SELECT a FROM t) EXCEPT (SELECT 2) ORDER BY 1 LIMIT 1)) AS x",
            ),
            // One wrapper is enough for the whole chain.
            (
                "SELECT (((SELECT 1) UNION SELECT 2) INTERSECT SELECT 2)",
                "SELECT (SELECT * FROM (((SELECT 1) UNION SELECT 2) INTERSECT SELECT 2))",
            ),
            (
                "SELECT ((SELECT 1) UNION SELECT 1), coalesce(((SELECT 2) INTERSECT SELECT 3), 0)",
                "SELECT (SELECT * FROM ((SELECT 1) UNION SELECT 1)), coalesce((SELECT * FROM ((SELECT 2) INTERSECT SELECT 3)), 0)",
            ),
            (
                "SELECT 1 = ANY ((SELECT 1) UNION SELECT 2)",
                "SELECT 1 = ANY (SELECT * FROM ((SELECT 1) UNION SELECT 2))",
            ),
            (
                "SELECT 1 > ALL (((SELECT 1) UNION SELECT 2))",
                "SELECT 1 > ALL (SELECT * FROM (((SELECT 1) UNION SELECT 2)))",
            ),
        ] {
            assert_eq!(
                rewrite_scalar_set_operations(sql).as_deref(),
                Some(expected),
                "{sql}"
            );
        }
    }

    #[test]
    fn surrounding_text_is_copied_unchanged() {
        let sql = "SELECT E'\\n(''é' AS \"ü (\", -- ((SELECT 1) UNION\n\
                   \t(/* ) */ (SELECT 'é)')\r\n UNION SELECT $$)$$ -- )\n) AS v";
        let expected = "SELECT E'\\n(''é' AS \"ü (\", -- ((SELECT 1) UNION\n\
                   \t(SELECT * FROM (/* ) */ (SELECT 'é)')\r\n UNION SELECT $$)$$ -- )\n)) AS v";
        assert_eq!(
            rewrite_scalar_set_operations(sql).as_deref(),
            Some(expected)
        );
    }

    /// Where the parser already expects a query nothing is wrapped, even in a
    /// statement that needs a wrapper elsewhere.
    #[test]
    fn query_positions_keep_their_text() {
        let sql = "WITH w AS ((SELECT 1 AS a, 2 AS b) UNION SELECT 3, 4) \
                   SELECT ((SELECT 5) UNION SELECT 5) \
                   FROM ((SELECT a FROM w) UNION SELECT 6) s \
                   WHERE EXISTS ((SELECT 1) UNION SELECT 2)";
        let expected = sql.replace(
            "((SELECT 5) UNION SELECT 5)",
            "(SELECT * FROM ((SELECT 5) UNION SELECT 5))",
        );
        assert_eq!(rewrite_scalar_set_operations(sql), Some(expected), "{sql}");
    }

    #[test]
    fn other_sql_is_left_alone() {
        for sql in [
            "SELECT 1",
            "(SELECT 2) UNION SELECT 2",
            "((SELECT 2)) UNION SELECT 2",
            "SELECT (SELECT 2 UNION SELECT 2)",
            "SELECT (SELECT 2 UNION (SELECT 2))",
            "SELECT * FROM ((SELECT 1) UNION SELECT 2) t",
            "SELECT 1 WHERE EXISTS ((SELECT 1) UNION SELECT 2)",
            "SELECT 1 IN ((SELECT 1) UNION SELECT 2)",
            "SELECT 1 NOT IN (((SELECT 1) UNION SELECT 2))",
            "INSERT INTO t ((SELECT 1) UNION SELECT 2)",
            "SELECT '((SELECT 2) UNION SELECT 2)'",
            // Errors in PostgreSQL too: these lists take expressions.
            "VALUES ((SELECT 1) UNION SELECT 2)",
            "SELECT coalesce((SELECT 1) UNION SELECT 2)",
            "SELECT ((SELECT 2) UNION SELECT 2",
            "SELECT ((SELECT 2) UNION SELECT 2) 3 4",
            "SELECT ((SELECT 2) UNION)",
        ] {
            assert_eq!(rewrite_scalar_set_operations(sql), None, "{sql}");
        }
    }
}

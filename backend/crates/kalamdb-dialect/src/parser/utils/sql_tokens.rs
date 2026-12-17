//! Keyword and clause lookup over the `KalamDbDialect` token stream.
//!
//! Custom DDL parsers use this to locate clauses without scanning raw text. String literals,
//! quoted identifiers and comments are whole tokens here, so a keyword inside one never matches,
//! and every offset indexes the original SQL instead of a case-folded copy.

use std::ops::Range;

use sqlparser::tokenizer::Token;

use crate::parser::KalamParser;

struct SqlToken {
    token: Token,
    /// Byte range in the original SQL.
    span: Range<usize>,
}

/// Significant tokens of one statement. Whitespace, comments and trailing semicolons are dropped.
///
/// Positions taken and returned by the lookup methods are token indexes.
pub(crate) struct SqlTokens<'a> {
    sql: &'a str,
    tokens: Vec<SqlToken>,
}

impl<'a> SqlTokens<'a> {
    pub(crate) fn tokenize(sql: &'a str) -> Result<Self, String> {
        let spanned = KalamParser::tokenize_with_location(sql).map_err(|e| e.to_string())?;

        // Tokens are contiguous, so a token ends where the next one starts.
        let mut starts = Vec::with_capacity(spanned.len() + 1);
        let mut chars = sql.char_indices();
        let (mut line, mut column) = (1, 1);
        let mut offset = 0;
        for token in &spanned {
            while (line, column) != (token.span.start.line, token.span.start.column) {
                let Some((index, ch)) = chars.next() else {
                    break;
                };
                offset = index + ch.len_utf8();
                if ch == '\n' {
                    line += 1;
                    column = 1;
                } else {
                    column += 1;
                }
            }
            starts.push(offset);
        }
        starts.push(sql.len());

        let mut tokens: Vec<SqlToken> = spanned
            .into_iter()
            .enumerate()
            .filter(|(_, spanned)| !matches!(spanned.token, Token::Whitespace(_) | Token::EOF))
            .map(|(index, spanned)| SqlToken {
                token: spanned.token,
                span: starts[index]..starts[index + 1],
            })
            .collect();
        while tokens.last().is_some_and(|last| last.token == Token::SemiColon) {
            tokens.pop();
        }
        Ok(Self { sql, tokens })
    }

    /// Position after `phrase` when the statement starts with it.
    pub(crate) fn strip_prefix(&self, phrase: &str) -> Option<usize> {
        self.match_phrase(phrase, 0)
    }

    /// Position after `phrase` when it starts at `from`.
    pub(crate) fn match_phrase(&self, phrase: &str, from: usize) -> Option<usize> {
        let mut at = from;
        for keyword in phrase.split_ascii_whitespace() {
            if !self.is_keyword(at, keyword) {
                return None;
            }
            at += 1;
        }
        Some(at)
    }

    /// First occurrence of `phrase` at or after `from`, outside parentheses.
    pub(crate) fn find(&self, phrase: &str, from: usize) -> Option<Range<usize>> {
        let mut depth = 0usize;
        for at in from..self.tokens.len() {
            match self.tokens[at].token {
                Token::LParen => depth += 1,
                Token::RParen => depth = depth.saturating_sub(1),
                _ if depth == 0 => {
                    if let Some(end) = self.match_phrase(phrase, at) {
                        return Some(at..end);
                    }
                },
                _ => {},
            }
        }
        None
    }

    pub(crate) fn contains(&self, phrase: &str) -> bool {
        self.find(phrase, 0).is_some()
    }

    pub(crate) fn len(&self) -> usize {
        self.tokens.len()
    }

    pub(crate) fn token(&self, at: usize) -> Option<&Token> {
        self.tokens.get(at).map(|token| &token.token)
    }

    /// Byte range in the original SQL covered by the tokens in `range`.
    pub(crate) fn span(&self, range: Range<usize>) -> Range<usize> {
        match self.tokens.get(range) {
            Some([first, .., last]) => first.span.start..last.span.end,
            Some([only]) => only.span.clone(),
            _ => self.sql.len()..self.sql.len(),
        }
    }

    /// Original SQL covered by the tokens in `range`, trimmed to the first and last token.
    pub(crate) fn text(&self, range: Range<usize>) -> &'a str {
        &self.sql[self.span(range)]
    }

    /// Original SQL from the token at `from` to the end of the statement.
    pub(crate) fn text_from(&self, from: usize) -> &'a str {
        self.text(from..self.tokens.len())
    }

    /// Original SQL with comments removed and the gaps between tokens reduced to one space.
    pub(crate) fn normalized(&self) -> String {
        let mut out = String::with_capacity(self.sql.len());
        let mut previous_end = 0;
        for token in &self.tokens {
            if !out.is_empty() && token.span.start > previous_end {
                out.push(' ');
            }
            out.push_str(&self.sql[token.span.clone()]);
            previous_end = token.span.end;
        }
        out
    }

    /// Unseparated run of tokens at `at`, such as `app.events`, and the position after it.
    pub(crate) fn word(&self, at: usize) -> Option<(&'a str, usize)> {
        let mut end = at + 1;
        while self.is_glued(end) {
            end += 1;
        }
        (at < self.tokens.len()).then(|| (self.text(at..end), end))
    }

    /// Dotted name at `at` without the whitespace or comments around its dots, and the position
    /// after it.
    pub(crate) fn object_name(&self, at: usize) -> Option<(String, usize)> {
        let (first, mut end) = self.word(at)?;
        let mut name = first.to_string();
        while self.tokens[end - 1].token == Token::Period || self.token(end) == Some(&Token::Period)
        {
            let Some((part, next)) = self.word(end) else {
                break;
            };
            name.push_str(part);
            end = next;
        }
        Some((name, end))
    }

    /// Value after a keyword: an unescaped string literal, a double-quoted word, or a bare word.
    pub(crate) fn value(&self, at: usize) -> Option<String> {
        match self.token(at)? {
            Token::Word(word) if word.quote_style.is_some() => Some(word.value.clone()),
            token => string_literal(token)
                .map(str::to_string)
                .or_else(|| self.word(at).map(|(word, _)| word.to_string())),
        }
    }

    /// String literal after `phrase`, or `None` when the clause is absent.
    ///
    /// A clause that is present without a string literal is an error.
    pub(crate) fn string_clause(
        &self,
        phrase: &str,
        from: usize,
    ) -> Result<Option<String>, String> {
        let Some(clause) = self.find(phrase, from) else {
            return Ok(None);
        };
        let at = match self.token(clause.end) {
            Some(Token::Eq) => clause.end + 1,
            _ => clause.end,
        };
        self.token(at)
            .and_then(string_literal)
            .map(|value| Some(value.to_string()))
            .ok_or_else(|| format!("Missing quoted value after {phrase}"))
    }

    /// True when the token at `at` follows the previous token with nothing between them.
    fn is_glued(&self, at: usize) -> bool {
        at > 0
            && at < self.tokens.len()
            && self.tokens[at - 1].span.end == self.tokens[at].span.start
    }

    /// True for an unquoted standalone word. The `group` in `my.group` or `group-a` is a name.
    fn is_keyword(&self, at: usize, keyword: &str) -> bool {
        let Some(Token::Word(word)) = self.token(at) else {
            return false;
        };
        if word.quote_style.is_some() || !word.value.eq_ignore_ascii_case(keyword) {
            return false;
        }
        let starts = !self.is_glued(at) || is_separator(&self.tokens[at - 1].token);
        let ends = !self.is_glued(at + 1) || is_separator(&self.tokens[at + 1].token);
        starts && ends
    }
}

/// Tokens that can touch a keyword without making it part of a name.
fn is_separator(token: &Token) -> bool {
    matches!(
        token,
        Token::LParen | Token::RParen | Token::Comma | Token::Eq | Token::SemiColon
    ) || string_literal(token).is_some()
}

/// Unescaped value of a string literal token.
pub(crate) fn string_literal(token: &Token) -> Option<&str> {
    match token {
        Token::SingleQuotedString(value)
        | Token::EscapedStringLiteral(value)
        | Token::UnicodeStringLiteral(value) => Some(value),
        Token::DollarQuotedString(value) => Some(&value.value),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offsets_index_the_original_sql() {
        // `İ`, `ŉ` and `ß` change byte length when uppercased.
        for text in ["مرحبا", "שלום", "你好", "🎉👩‍👩‍👧", "İstanbul ŉ ß ſ"]
        {
            let sql = format!("SET NAME '{text}'\n  -- {text}\n  SET CONFIG '{text}'");
            let tokens = SqlTokens::tokenize(&sql).unwrap();
            let clause = tokens.find("SET CONFIG", 0).unwrap();
            assert_eq!(tokens.text(clause.clone()), "SET CONFIG");
            assert_eq!(tokens.text_from(clause.end), format!("'{text}'"));
            assert_eq!(tokens.string_clause("SET NAME", 0).unwrap().as_deref(), Some(text));
        }
    }

    #[test]
    fn keywords_in_values_identifiers_and_comments_do_not_match() {
        for sql in [
            "X 'é NAME x'",
            "X 'it''s NAME x'",
            "X \"NAME\"",
            "X /* NAME */ y",
            "X -- NAME\n y",
            "X $$ NAME $$",
            "X my.NAME",
            "X NAME-a",
            "X (NAME)",
        ] {
            assert!(!SqlTokens::tokenize(sql).unwrap().contains("NAME"), "{sql}");
        }
        for sql in [
            "X 'é' name 'y'",
            "X 'é'/* c */NAME/* c */'y'",
            "X ('é')\tName='y'",
        ] {
            let tokens = SqlTokens::tokenize(sql).unwrap();
            assert_eq!(tokens.string_clause("NAME", 0).unwrap().as_deref(), Some("y"), "{sql}");
        }
    }

    #[test]
    fn object_name_joins_parts_across_gaps() {
        for sql in [
            "app.events x",
            "app./*c*/events x",
            "app/*c*/.events x",
            "app . events x",
            "app -- c\n . -- c\n events x",
        ] {
            let tokens = SqlTokens::tokenize(sql).unwrap();
            let (name, end) = tokens.object_name(0).unwrap();
            assert_eq!(name, "app.events", "{sql}");
            assert_eq!(tokens.text_from(end), "x", "{sql}");
        }
        let tokens = SqlTokens::tokenize("app.").unwrap();
        assert_eq!(tokens.object_name(0), Some(("app.".to_string(), 2)));
        assert_eq!(tokens.object_name(2), None);
    }

    #[test]
    fn string_clause_separates_absent_from_malformed() {
        let tokens = SqlTokens::tokenize("CREATE X NAME foo").unwrap();
        assert_eq!(tokens.string_clause("PATH", 0), Ok(None));
        assert!(tokens.string_clause("NAME", 0).is_err());
        assert!(SqlTokens::tokenize("CREATE X NAME 'foo").is_err());
    }
}

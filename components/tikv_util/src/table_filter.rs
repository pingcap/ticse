// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs::File,
    io::{BufRead, BufReader},
};

use regex::Regex;

/// A fully-qualified table name.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Table {
    /// Schema/database name.
    pub schema: String,
    /// Table name.
    pub name: String,
}

/// A filter for matching schemas and tables using TiDB table-filter rules.
pub trait TableFilter: Send + Sync {
    /// Return whether the fully-qualified table is accepted by the filter.
    fn match_table(&self, schema: &str, table: &str) -> bool;
    /// Return whether the schema may contain any table accepted by the filter.
    fn match_schema(&self, schema: &str) -> bool;
}

/// Parsed TiDB-compatible table-filter rules.
#[derive(Clone, Debug)]
pub struct TableRules {
    rules: Vec<TableRule>,
}

#[derive(Clone, Debug)]
struct TableRule {
    schema: Matcher,
    table: Matcher,
    positive: bool,
}

#[derive(Clone, Debug)]
enum Matcher {
    Literal(String),
    All,
    Regex(Regex),
}

impl Matcher {
    fn new_regex(pattern: &str) -> Result<Self, String> {
        if pattern == "(?s)^.*$" {
            return Ok(Self::All);
        }
        Regex::new(pattern)
            .map(Self::Regex)
            .map_err(|err| format!("invalid pattern: {err}"))
    }

    fn matches(&self, name: &str) -> bool {
        match self {
            Self::Literal(literal) => literal == name,
            Self::All => true,
            Self::Regex(regex) => regex.is_match(name),
        }
    }

    fn matches_all(&self) -> bool {
        matches!(self, Self::All)
    }

    fn to_lower(&self) -> Self {
        match self {
            Self::Literal(literal) => Self::Literal(literal.to_lowercase()),
            Self::All => Self::All,
            Self::Regex(regex) => {
                Self::Regex(Regex::new(&format!("(?i){}", regex.as_str())).unwrap())
            }
        }
    }
}

impl TableFilter for TableRules {
    fn match_table(&self, schema: &str, table: &str) -> bool {
        self.rules
            .iter()
            .rev()
            .find(|rule| rule.schema.matches(schema) && rule.table.matches(table))
            .is_some_and(|rule| rule.positive)
    }

    fn match_schema(&self, schema: &str) -> bool {
        self.rules
            .iter()
            .rev()
            .find(|rule| rule.schema.matches(schema) && (rule.positive || rule.table.matches_all()))
            .is_some_and(|rule| rule.positive)
    }
}

impl TableRules {
    /// Parse serialized TiDB table-filter rules. The parsed rules are
    /// case-sensitive.
    pub fn parse<T: AsRef<str>>(rules: &[T]) -> Result<Self, String> {
        let mut parser = Parser::new("<cmdline>");
        for rule in rules {
            parser.parse_rule(rule.as_ref(), true)?;
        }
        Ok(Self {
            rules: parser.rules,
        })
    }

    /// Return a case-insensitive copy of this table filter.
    pub fn case_insensitive(&self) -> CaseInsensitiveTableRules {
        CaseInsensitiveTableRules {
            inner: Self {
                rules: self
                    .rules
                    .iter()
                    .map(|rule| TableRule {
                        schema: rule.schema.to_lower(),
                        table: rule.table.to_lower(),
                        positive: rule.positive,
                    })
                    .collect(),
            },
        }
    }
}

/// Parse serialized TiDB table-filter rules. The parsed rules are
/// case-sensitive.
pub fn parse<T: AsRef<str>>(rules: &[T]) -> Result<TableRules, String> {
    TableRules::parse(rules)
}

/// Return a case-insensitive copy of the table filter.
pub fn case_insensitive(filter: &TableRules) -> CaseInsensitiveTableRules {
    filter.case_insensitive()
}

/// A case-insensitive table filter wrapper.
#[derive(Clone, Debug)]
pub struct CaseInsensitiveTableRules {
    inner: TableRules,
}

impl TableFilter for CaseInsensitiveTableRules {
    fn match_table(&self, schema: &str, table: &str) -> bool {
        self.inner
            .match_table(&schema.to_lowercase(), &table.to_lowercase())
    }

    fn match_schema(&self, schema: &str) -> bool {
        self.inner.match_schema(&schema.to_lowercase())
    }
}

struct Parser {
    rules: Vec<TableRule>,
    file_name: String,
    line_num: usize,
}

impl Parser {
    fn new(file_name: &str) -> Self {
        Self {
            rules: Vec::new(),
            file_name: file_name.to_owned(),
            line_num: 1,
        }
    }

    fn parse_rule(&mut self, line: &str, can_import: bool) -> Result<(), String> {
        let mut line = line.trim_matches(|ch| ch == ' ' || ch == '\t');
        if line.is_empty() || line.starts_with('#') {
            return Ok(());
        }

        if let Some(file_name) = line.strip_prefix('@') {
            if !can_import {
                return Err(self.error("importing filter files recursively is not allowed"));
            }
            return self.import_file(file_name);
        }

        let positive = if let Some(rest) = line.strip_prefix('!') {
            line = rest;
            false
        } else {
            true
        };

        let (schema, rest) = self.parse_pattern(line, true)?;
        let rest = rest.strip_prefix('.').ok_or_else(|| {
            self.error("syntax error: missing '.' between schema and table patterns")
        })?;
        let (table, rest) = self.parse_pattern(rest, true)?;
        if !rest.is_empty() {
            return Err(self.error("syntax error: stray characters after table pattern"));
        }

        self.rules.push(TableRule {
            schema,
            table,
            positive,
        });
        Ok(())
    }

    fn parse_pattern<'a>(
        &self,
        line: &'a str,
        needs_dot_separator: bool,
    ) -> Result<(Matcher, &'a str), String> {
        if line.is_empty() {
            return Err(self.error("syntax error: missing pattern"));
        }
        match line.as_bytes()[0] {
            b'/' => self.parse_regex(line),
            b'"' => self.parse_quoted(line, '"', "\"\""),
            b'`' => self.parse_quoted(line, '`', "``"),
            _ => self.parse_wildcard(line, needs_dot_separator),
        }
    }

    fn parse_regex<'a>(&self, line: &'a str) -> Result<(Matcher, &'a str), String> {
        let mut pattern = String::new();
        let mut escaped = false;
        for (offset, ch) in line[1..].char_indices() {
            let i = offset + 1;
            if escaped {
                if ch != '/' {
                    pattern.push('\\');
                }
                pattern.push(ch);
                escaped = false;
                continue;
            }
            match ch {
                '\\' => escaped = true,
                '/' => {
                    return Ok((
                        Matcher::new_regex(&pattern).map_err(|err| self.error(&err))?,
                        &line[i + 1..],
                    ));
                }
                _ => pattern.push(ch),
            }
        }
        Err(self.error("syntax error: incomplete regexp"))
    }

    fn parse_quoted<'a>(
        &self,
        line: &'a str,
        quote: char,
        escaped_quote: &str,
    ) -> Result<(Matcher, &'a str), String> {
        let mut i = quote.len_utf8();
        while i < line.len() {
            let ch = line[i..].chars().next().unwrap();
            if ch == quote {
                let next = i + ch.len_utf8();
                if line[next..].starts_with(quote) {
                    i = next + ch.len_utf8();
                    continue;
                }
                let name = line[quote.len_utf8()..i].replace(escaped_quote, &quote.to_string());
                return Ok((Matcher::Literal(name), &line[next..]));
            }
            i += ch.len_utf8();
        }
        Err(self.error("syntax error: incomplete quoted identifier"))
    }

    fn parse_wildcard<'a>(
        &self,
        line: &'a str,
        needs_dot_separator: bool,
    ) -> Result<(Matcher, &'a str), String> {
        let mut literal = String::with_capacity(line.len());
        let mut pattern = String::from("(?s)^");
        let mut is_literal = true;
        let mut i = 0;

        while i < line.len() {
            let ch = line[i..].chars().next().unwrap();
            match ch {
                '\\' => {
                    let next = i + ch.len_utf8();
                    if next == line.len() {
                        return Err(self.error(r"syntax error: cannot place \ at end of line"));
                    }
                    let esc = line[next..].chars().next().unwrap();
                    if esc.is_ascii_alphanumeric() {
                        return Err(self.error(&format!(
                            r"cannot escape a letter or number (\{esc}), it is reserved for future extension"
                        )));
                    }
                    literal.push(esc);
                    pattern.push_str(&regex::escape(&esc.to_string()));
                    i = next + esc.len_utf8();
                }
                '.' if needs_dot_separator => break,
                '.' => return Err(self.error("unexpected special character '.'")),
                '*' => {
                    is_literal = false;
                    pattern.push_str(".*");
                    i += 1;
                }
                '?' => {
                    is_literal = false;
                    pattern.push('.');
                    i += 1;
                }
                '[' => {
                    is_literal = false;
                    let end = self.parse_char_class(line, i, &mut pattern)?;
                    i = end;
                }
                _ => {
                    if !(ch == '$' || ch == '_' || ch.is_ascii_alphanumeric() || !ch.is_ascii()) {
                        return Err(self.error(&format!("unexpected special character '{ch}'")));
                    }
                    literal.push(ch);
                    pattern.push_str(&regex::escape(&ch.to_string()));
                    i += ch.len_utf8();
                }
            }
        }

        if is_literal {
            Ok((Matcher::Literal(literal), &line[i..]))
        } else {
            pattern.push('$');
            Ok((
                Matcher::new_regex(&pattern).map_err(|err| self.error(&err))?,
                &line[i..],
            ))
        }
    }

    fn parse_char_class(
        &self,
        line: &str,
        start: usize,
        pattern: &mut String,
    ) -> Result<usize, String> {
        let mut i = start + 1;
        if i < line.len() && line[i..].starts_with('!') {
            pattern.push_str("[^");
            i += 1;
        } else if i < line.len() && line[i..].starts_with('^') {
            pattern.push_str(r"[\^");
            i += 1;
        } else {
            pattern.push('[');
        }

        let mut has_char = false;
        while i < line.len() {
            let ch = line[i..].chars().next().unwrap();
            if ch == ']' && has_char {
                pattern.push(']');
                return Ok(i + 1);
            }
            if ch == '\\' {
                let next = i + 1;
                if next == line.len() {
                    return Err(self.error("syntax error: failed to parse character class"));
                }
                let esc = line[next..].chars().next().unwrap();
                if esc.is_ascii_alphanumeric() {
                    return Err(self.error(&format!(
                        r"cannot escape a letter or number (\{esc}), it is reserved for future extension"
                    )));
                }
                pattern.push('\\');
                pattern.push(esc);
                i = next + esc.len_utf8();
            } else {
                pattern.push(ch);
                i += ch.len_utf8();
            }
            has_char = true;
        }
        Err(self.error("syntax error: failed to parse character class"))
    }

    fn import_file(&mut self, file_name: &str) -> Result<(), String> {
        let file = File::open(file_name)
            .map_err(|err| self.error(&format!("cannot open filter file: {err}")))?;
        let old_file_name = std::mem::replace(&mut self.file_name, file_name.to_owned());
        let old_line_num = self.line_num;
        self.line_num = 1;

        for line in BufReader::new(file).lines() {
            let line =
                line.map_err(|err| self.error(&format!("cannot read filter file: {err}")))?;
            self.parse_rule(&line, false)?;
            self.line_num += 1;
        }

        self.file_name = old_file_name;
        self.line_num = old_line_num;
        Ok(())
    }

    fn error(&self, msg: &str) -> String {
        format!("at {}:{}: {}", self.file_name, self.line_num, msg)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use tempfile::NamedTempFile;

    use super::*;

    fn parse_rules(rules: &[&str]) -> TableRules {
        TableRules::parse(
            &rules
                .iter()
                .map(|rule| rule.to_string())
                .collect::<Vec<_>>(),
        )
        .unwrap()
    }

    #[test]
    fn test_allowlist_blocklist_last_match_wins() {
        let filter = parse_rules(&["*.*", "!db.secret", "db.secret"]);
        assert!(filter.match_table("db", "secret"));
        assert!(filter.match_table("other", "table"));

        let filter = parse_rules(&["*.*", "db.secret", "!db.secret"]);
        assert!(!filter.match_table("db", "secret"));
        assert!(filter.match_table("db", "public"));
        assert!(!parse_rules(&["!*.secret"]).match_table("db", "public"));
    }

    #[test]
    fn test_case_insensitive_matching() {
        let filter = parse_rules(&["Db.Tbl", "!Db.Skip"]).case_insensitive();
        assert!(filter.match_table("db", "tbl"));
        assert!(filter.match_table("DB", "TBL"));
        assert!(!filter.match_table("db", "skip"));
    }

    #[test]
    fn test_quoted_dots_and_regex() {
        let filter = parse_rules(&[
            "`db.with.dot`.`tbl.with.dot`",
            r"/^prod_[0-9]+$/./^orders_/",
        ]);
        assert!(filter.match_table("db.with.dot", "tbl.with.dot"));
        assert!(filter.match_table("prod_12", "orders_archive"));
        assert!(!filter.match_table("xprod_12", "orders_archive"));
    }

    #[test]
    fn test_escape_validation() {
        TableRules::parse(&[r"db\.tbl.*".to_string()]).unwrap();
        TableRules::parse(&[r"db\.tbl".to_string()]).unwrap_err();
        TableRules::parse(&[r"db\n.tbl".to_string()]).unwrap_err();
        TableRules::parse(&[r"db\.tbl\".to_string()]).unwrap_err();
        TableRules::parse(&["db.[".to_string()]).unwrap_err();
    }

    #[test]
    fn test_match_schema() {
        let filter = parse_rules(&["db.tbl", "!blocked.*", "!db2.tbl", "db2.tbl"]);
        assert!(filter.match_schema("db"));
        assert!(!filter.match_schema("blocked"));
        assert!(filter.match_schema("db2"));
        assert!(!filter.match_schema("unknown"));
    }

    #[test]
    fn test_import_file_non_recursive() {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "# comment").unwrap();
        writeln!(file, "file_db.*").unwrap();
        let filter = TableRules::parse(&[format!("@{}", file.path().display())]).unwrap();
        assert!(filter.match_table("file_db", "table"));

        let mut nested = NamedTempFile::new().unwrap();
        writeln!(nested, "@{}", file.path().display()).unwrap();
        TableRules::parse(&[format!("@{}", nested.path().display())]).unwrap_err();
    }
}

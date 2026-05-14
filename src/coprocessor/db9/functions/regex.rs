use super::super::*;

fn db9_regex_cache() -> std::sync::MutexGuard<'static, LruCache<String, fancy_regex::Regex>> {
    // Regex cache entries are rebuildable. Recovering a poisoned cache avoids
    // turning one failed regex request into process-wide panics.
    DB9_REGEX_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(in super::super) fn get_or_compile_db9_regex(pattern: &str) -> Result<fancy_regex::Regex> {
    let key = pattern.to_owned();
    if let Some(re) = db9_regex_cache().get(&key).cloned() {
        return Ok(re);
    }

    let re = fancy_regex::Regex::new(pattern)
        .map_err(|err| invalid_fancy_regular_expression_error(&err))?;
    let mut cache = db9_regex_cache();
    if let Some(re) = cache.get(&key).cloned() {
        return Ok(re);
    }
    cache.insert(key, re.clone());
    Ok(re)
}

fn summarize_fancy_regex_error(err: &fancy_regex::Error) -> String {
    match err {
        fancy_regex::Error::ParseError(_, parse_error) => match parse_error {
            fancy_regex::ParseError::UnclosedOpenParen => "parentheses () not balanced".to_owned(),
            fancy_regex::ParseError::InvalidClass => "brackets [] not balanced".to_owned(),
            _ => err.to_string(),
        },
        other => other.to_string(),
    }
}

fn invalid_fancy_regular_expression_error(err: &fancy_regex::Error) -> Error {
    Error::Other(format!(
        "invalid regular expression: {}",
        summarize_fancy_regex_error(err)
    ))
}

fn pg_regex_invalid_escape_sequence_error() -> Error {
    Error::Other("invalid regular expression: invalid escape \\ sequence".to_owned())
}

fn pg_regex_invalid_embedded_option_error() -> Error {
    Error::Other("invalid regular expression: invalid embedded option".to_owned())
}

fn unsupported_pg_regex_bracket_construct_error(function_name: &str) -> Error {
    Error::Other(format!(
        "DB9 function '{}' regex pattern uses PostgreSQL bracket expression syntax unsupported by this codec surface",
        function_name
    ))
}

fn invalid_regex_option_error(flag: char) -> Error {
    Error::Other(format!(
        "invalid regular expression option: \"{}\"",
        flag.escape_default()
    ))
}

fn unsupported_global_regex_option_error(function_name: &str) -> Error {
    Error::Other(format!(
        "{function_name}() does not support the \"global\" option"
    ))
}

fn apply_pg_newline_mode_flag(
    flag: char,
    multiline: &mut bool,
    dot_matches_new_line: &mut bool,
) -> bool {
    match flag {
        'm' | 'n' => {
            *multiline = true;
            *dot_matches_new_line = false;
            true
        }
        'p' => {
            *multiline = false;
            *dot_matches_new_line = false;
            true
        }
        'w' => {
            *multiline = true;
            *dot_matches_new_line = true;
            true
        }
        's' => {
            *multiline = false;
            *dot_matches_new_line = true;
            true
        }
        _ => false,
    }
}

fn build_pg_regex_inline_flags(
    case_insensitive: bool,
    multiline: bool,
    dot_matches_new_line: bool,
    ignore_whitespace: bool,
) -> String {
    let mut inline_flags = String::new();
    if case_insensitive {
        inline_flags.push('i');
    }
    if multiline {
        inline_flags.push('m');
    }
    if dot_matches_new_line {
        inline_flags.push('s');
    }
    if ignore_whitespace {
        inline_flags.push('x');
    }
    inline_flags
}

fn pg_regex_has_pg_invalid_escape(pattern: &str) -> bool {
    let chars: Vec<char> = pattern.chars().collect();
    let mut idx = 0usize;

    while idx < chars.len() {
        if chars[idx] != '\\' {
            idx += 1;
            continue;
        }

        let slash_start = idx;
        while idx < chars.len() && chars[idx] == '\\' {
            idx += 1;
        }
        let slash_count = idx - slash_start;
        if slash_count % 2 == 0 || idx >= chars.len() {
            continue;
        }

        match chars[idx] {
            'p' | 'P' => return true,
            'x' if matches!(chars.get(idx + 1), Some('{')) => return true,
            _ => {}
        }
        idx += 1;
    }

    false
}

fn pg_regex_has_pg_bracket_construct(pattern: &str) -> bool {
    let mut escaped = false;
    for (index, ch) in pattern.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            continue;
        }
        if ch == '[' {
            let rest = &pattern[index..];
            if rest.starts_with("[:") || rest.starts_with("[.") || rest.starts_with("[=") {
                return true;
            }
        }
    }
    false
}

fn validate_pg_regex_embedded_options(pattern: &str) -> Result<()> {
    const PG_INLINE_OPTION_FLAGS: &str = "bceimnpqstwx";

    let chars: Vec<char> = pattern.chars().collect();
    let mut idx = 0usize;
    let mut escaped = false;
    let mut in_class = false;
    let mut saw_prefix_options = false;

    while idx < chars.len() {
        let ch = chars[idx];
        if escaped {
            escaped = false;
            idx += 1;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            idx += 1;
            continue;
        }
        if in_class {
            if ch == ']' {
                in_class = false;
            }
            idx += 1;
            continue;
        }
        if ch == '[' {
            in_class = true;
            idx += 1;
            continue;
        }
        if ch != '(' || !matches!(chars.get(idx + 1), Some('?')) {
            idx += 1;
            continue;
        }

        match chars.get(idx + 2).copied() {
            Some(':') | Some('=') | Some('!') => {}
            Some('<') if matches!(chars.get(idx + 3), Some('=') | Some('!')) => {}
            Some('<') | Some('P') => return Err(pg_regex_invalid_embedded_option_error()),
            Some(flag) if flag.is_ascii_alphabetic() || flag == '-' => {
                let mut end = idx + 2;
                while end < chars.len() && chars[end] != ')' && chars[end] != ':' {
                    if !PG_INLINE_OPTION_FLAGS.contains(chars[end]) {
                        return Err(pg_regex_invalid_embedded_option_error());
                    }
                    end += 1;
                }
                if matches!(chars.get(end), Some(':')) {
                    return Err(pg_regex_invalid_embedded_option_error());
                }
                if matches!(chars.get(end), Some(')')) {
                    if idx != 0 || saw_prefix_options {
                        return Err(pg_regex_invalid_embedded_option_error());
                    }
                    saw_prefix_options = true;
                }
            }
            _ => {}
        }
        idx += 1;
    }

    Ok(())
}

fn translate_pg_regex_escapes(pattern: &str) -> Result<String> {
    if pg_regex_has_pg_invalid_escape(pattern) {
        return Err(pg_regex_invalid_escape_sequence_error());
    }
    validate_pg_regex_embedded_options(pattern)?;

    let mut translated = String::with_capacity(pattern.len());
    let mut chars = pattern.chars().peekable();

    while let Some(ch) = chars.next() {
        if ch != '\\' {
            translated.push(ch);
            continue;
        }

        let mut slash_count = 1usize;
        while matches!(chars.peek(), Some('\\')) {
            chars.next();
            slash_count += 1;
        }

        match chars.peek().copied() {
            Some('b') if slash_count % 2 == 1 => {
                for _ in 0..slash_count - 1 {
                    translated.push('\\');
                }
                chars.next();
                translated.push('\u{0008}');
            }
            Some('y') if slash_count % 2 == 1 => {
                for _ in 0..slash_count - 1 {
                    translated.push('\\');
                }
                chars.next();
                translated.push_str(r"\b");
            }
            Some('Y') if slash_count % 2 == 1 => {
                for _ in 0..slash_count - 1 {
                    translated.push('\\');
                }
                chars.next();
                translated.push_str(r"\B");
            }
            Some('m') if slash_count % 2 == 1 => {
                for _ in 0..slash_count - 1 {
                    translated.push('\\');
                }
                chars.next();
                translated.push_str(r"\b(?=\w)");
            }
            Some('M') if slash_count % 2 == 1 => {
                for _ in 0..slash_count - 1 {
                    translated.push('\\');
                }
                chars.next();
                translated.push_str(r"(?<=\w)\b");
            }
            _ => {
                for _ in 0..slash_count {
                    translated.push('\\');
                }
            }
        }
    }

    Ok(translated)
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct RegexpFlags {
    global: bool,
    case_insensitive: bool,
    multiline: bool,
    dot_matches_new_line: bool,
    ignore_whitespace: bool,
    literal_pattern: bool,
}

fn parse_regexp_pattern_flags(
    flags: &str,
    function_name: &str,
    reject_global: bool,
) -> Result<RegexpFlags> {
    // PostgreSQL defaults to the non-newline-sensitive "s" mode, so dot
    // matches newline unless the caller explicitly asks for n/p behavior.
    let mut parsed = RegexpFlags {
        dot_matches_new_line: true,
        ..RegexpFlags::default()
    };

    for flag in flags.chars() {
        match flag {
            'c' => parsed.case_insensitive = false,
            'g' if reject_global => {
                return Err(unsupported_global_regex_option_error(function_name));
            }
            'g' => parsed.global = true,
            'i' => parsed.case_insensitive = true,
            'q' => parsed.literal_pattern = true,
            't' => {}
            'x' => parsed.ignore_whitespace = true,
            flag if apply_pg_newline_mode_flag(
                flag,
                &mut parsed.multiline,
                &mut parsed.dot_matches_new_line,
            ) => {}
            _ => return Err(invalid_regex_option_error(flag)),
        }
    }

    Ok(parsed)
}

fn build_pg_regex_pattern(pattern: &str, flags: RegexpFlags) -> Result<String> {
    let pattern = if flags.literal_pattern {
        regex::escape(pattern)
    } else {
        translate_pg_regex_escapes(pattern)?
    };
    let inline_flags = build_pg_regex_inline_flags(
        flags.case_insensitive,
        flags.multiline,
        flags.dot_matches_new_line,
        flags.ignore_whitespace,
    );
    Ok(if inline_flags.is_empty() {
        pattern
    } else {
        format!("(?{inline_flags}){pattern}")
    })
}

fn expand_pg_regexp_replacement(
    out: &mut String,
    replacement: &str,
    captures: &fancy_regex::Captures<'_>,
) -> Result<()> {
    let mut chars = replacement.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            '\\' => match chars.next() {
                Some('&') => {
                    if let Some(matched) = captures.get(0) {
                        append_checked(out, matched.as_str())?;
                    }
                }
                Some('0') => {
                    append_checked(out, "\\0")?;
                }
                Some(digit @ '1'..='9') => {
                    if let Some(group) = captures.get(digit.to_digit(10).unwrap() as usize) {
                        append_checked(out, group.as_str())?;
                    }
                }
                Some('\\') => append_checked(out, "\\")?,
                Some(other) => push_char_checked(out, other)?,
                None => append_checked(out, "\\")?,
            },
            other => push_char_checked(out, other)?,
        }
    }

    Ok(())
}

fn apply_pg_regexp_replace(
    regex: &fancy_regex::Regex,
    source: &str,
    replacement: &str,
    global: bool,
) -> Result<String> {
    if !global {
        if let Some(captures) = regex
            .captures(source)
            .map_err(|err| invalid_fancy_regular_expression_error(&err))?
        {
            if let Some(matched) = captures.get(0) {
                let mut out = String::new();
                append_checked(&mut out, &source[..matched.start()])?;
                expand_pg_regexp_replacement(&mut out, replacement, &captures)?;
                append_checked(&mut out, &source[matched.end()..])?;
                return Ok(out);
            }
        }
        check_output_byte_size(source.len())?;
        return Ok(source.to_owned());
    }

    let mut out = String::new();
    let mut last_end = 0;
    for captures in regex.captures_iter(source) {
        let captures = captures.map_err(|err| invalid_fancy_regular_expression_error(&err))?;
        let Some(matched) = captures.get(0) else {
            continue;
        };
        append_checked(&mut out, &source[last_end..matched.start()])?;
        expand_pg_regexp_replacement(&mut out, replacement, &captures)?;
        last_end = matched.end();
    }
    append_checked(&mut out, &source[last_end..])?;
    Ok(out)
}

fn append_checked(out: &mut String, value: &str) -> Result<()> {
    check_output_byte_size(out.len().saturating_add(value.len()))?;
    out.push_str(value);
    Ok(())
}

pub(in super::super) fn regex_arg_text(value: StoredValue) -> Result<Option<String>> {
    match value {
        StoredValue::Null => Ok(None),
        StoredValue::Text(value) => Ok(Some(value)),
        other => Ok(Some(stored_value_to_string(&other)?)),
    }
}

fn build_db9_regex(
    pattern: String,
    flags: &str,
    reject_global: bool,
    function_name: &str,
) -> Result<(fancy_regex::Regex, RegexpFlags)> {
    let parsed_flags = parse_regexp_pattern_flags(flags, function_name, reject_global)?;
    if !parsed_flags.literal_pattern && pg_regex_has_pg_bracket_construct(&pattern) {
        return Err(unsupported_pg_regex_bracket_construct_error(function_name));
    }
    let pattern = build_pg_regex_pattern(&pattern, parsed_flags)?;
    get_or_compile_db9_regex(&pattern).map(|regex| (regex, parsed_flags))
}

pub(in super::super) fn validate_db9_regex_pattern_surface(
    function_name: &str,
    pattern: &str,
    flags: &str,
    reject_global: bool,
) -> Result<()> {
    build_db9_regex(pattern.to_owned(), flags, reject_global, function_name).map(|_| ())
}

pub(in super::super) fn eval_regex_predicate_function(
    function_name: &str,
    args: Vec<StoredValue>,
    case_insensitive: bool,
    negate: bool,
) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let Some(source) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let Some(pattern) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let flags = if case_insensitive { "i" } else { "" };
    let (regex, _) = build_db9_regex(pattern, flags, true, function_name)?;
    let matched = regex
        .is_match(&source)
        .map_err(|err| invalid_fancy_regular_expression_error(&err))?;
    Ok(StoredValue::Boolean(if negate {
        !matched
    } else {
        matched
    }))
}

pub(in super::super) fn eval_regexp_replace_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if !(3..=4).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 3 or 4 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let Some(source) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let Some(pattern) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let replacement = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        other => stored_value_to_string(&other)?,
    };
    let flags = match iter.next() {
        Some(StoredValue::Text(value)) => value,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(other) => stored_value_to_string(&other)?,
        None => String::new(),
    };
    let (regex, parsed_flags) = build_db9_regex(pattern, &flags, false, function_name)?;
    let result = apply_pg_regexp_replace(&regex, &source, &replacement, parsed_flags.global)?;
    Ok(StoredValue::Text(result))
}

pub(in super::super) fn eval_regexp_matches_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if !(2..=3).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 or 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let Some(source) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let Some(pattern) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let flags = match iter.next() {
        Some(StoredValue::Text(value)) => value,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(other) => stored_value_to_string(&other)?,
        None => String::new(),
    };
    let (regex, _) = build_db9_regex(pattern, &flags, true, function_name)?;
    let Some(captures) = regex
        .captures(&source)
        .map_err(|err| invalid_fancy_regular_expression_error(&err))?
    else {
        return Ok(StoredValue::Null);
    };

    let matches = captures
        .iter()
        .skip(if captures.len() > 1 { 1 } else { 0 })
        .map(|matched| match matched {
            Some(matched) => StoredValue::Text(matched.as_str().to_owned()),
            None => StoredValue::Null,
        })
        .collect::<Vec<_>>();
    if matches.is_empty() {
        if let Some(matched) = captures.get(0) {
            Ok(StoredValue::Array(vec![StoredValue::Text(
                matched.as_str().to_owned(),
            )]))
        } else {
            Ok(StoredValue::Null)
        }
    } else {
        Ok(StoredValue::Array(matches))
    }
}

pub(in super::super) fn eval_regexp_split_to_array_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if !(2..=3).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 or 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let Some(source) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let Some(pattern) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let flags = match iter.next() {
        Some(StoredValue::Text(value)) => value,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(other) => stored_value_to_string(&other)?,
        None => String::new(),
    };
    let (regex, _) = build_db9_regex(pattern, &flags, true, function_name)?;
    let mut parts: Vec<String> = regex
        .split(&source)
        .map(|part| {
            part.map(|value| value.to_owned())
                .map_err(|err| invalid_fancy_regular_expression_error(&err))
        })
        .collect::<Result<Vec<_>>>()?;

    // PostgreSQL suppresses boundary empties from zero-width matches at the
    // start/end of the input while preserving interior zero-width splits.
    if matches!(
        regex
            .find(&source)
            .map_err(|err| invalid_fancy_regular_expression_error(&err))?,
        Some(m) if m.start() == 0 && m.end() == 0
    ) && matches!(parts.first(), Some(s) if s.is_empty())
    {
        parts.remove(0);
    }
    let last_match = regex
        .find_iter(&source)
        .last()
        .transpose()
        .map_err(|err| invalid_fancy_regular_expression_error(&err))?;
    if matches!(last_match, Some(m) if m.start() == source.len() && m.end() == source.len())
        && matches!(parts.last(), Some(s) if s.is_empty())
    {
        parts.pop();
    }

    Ok(StoredValue::Array(
        parts.into_iter().map(StoredValue::Text).collect(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn regexp_replace_preserves_pg_null_short_circuit_order() {
        assert_eq!(
            eval_regexp_replace_function(
                "regexp_replace",
                vec![
                    StoredValue::Text("abc".to_owned()),
                    StoredValue::Text("([".to_owned()),
                    StoredValue::Null,
                ],
            )
            .unwrap(),
            StoredValue::Null
        );
        assert_eq!(
            eval_regexp_replace_function(
                "regexp_replace",
                vec![
                    StoredValue::Text("abc".to_owned()),
                    StoredValue::Text("([".to_owned()),
                    StoredValue::Text("x".to_owned()),
                    StoredValue::Null,
                ],
            )
            .unwrap(),
            StoredValue::Null
        );
    }

    #[test]
    fn regexp_replace_validates_flags_and_patterns_like_pg() {
        assert_eq!(
            eval_regexp_replace_function(
                "regexp_replace",
                vec![
                    StoredValue::Text("abc".to_owned()),
                    StoredValue::Text("a".to_owned()),
                    StoredValue::Text("x".to_owned()),
                    StoredValue::Text("z".to_owned()),
                ],
            )
            .unwrap_err()
            .to_string(),
            "invalid regular expression option: \"z\""
        );
        assert_eq!(
            eval_regexp_replace_function(
                "regexp_replace",
                vec![
                    StoredValue::Text("abc".to_owned()),
                    StoredValue::Text("([".to_owned()),
                    StoredValue::Text("x".to_owned()),
                ],
            )
            .unwrap_err()
            .to_string(),
            "invalid regular expression: brackets [] not balanced"
        );
    }

    #[test]
    fn regexp_replace_uses_pg_backref_replacement_syntax() {
        assert_eq!(
            eval_regexp_replace_function(
                "regexp_replace",
                vec![
                    StoredValue::Text("foobarbaz".to_owned()),
                    StoredValue::Text("b(..)".to_owned()),
                    StoredValue::Text("X\\1Y".to_owned()),
                    StoredValue::Text("g".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Text("fooXarYXazY".to_owned())
        );
        assert_eq!(
            eval_regexp_replace_function(
                "regexp_replace",
                vec![
                    StoredValue::Text("bar".to_owned()),
                    StoredValue::Text("bar".to_owned()),
                    StoredValue::Text("<\\&>".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Text("<bar>".to_owned())
        );
        assert_eq!(
            eval_regexp_replace_function(
                "regexp_replace",
                vec![
                    StoredValue::Text("bar".to_owned()),
                    StoredValue::Text("(bar)".to_owned()),
                    StoredValue::Text("$1".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Text("$1".to_owned())
        );
        assert_eq!(
            eval_regexp_replace_function(
                "regexp_replace",
                vec![
                    StoredValue::Text("abc".to_owned()),
                    StoredValue::Text("(a)(b)".to_owned()),
                    StoredValue::Text("\\10".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Text("a0c".to_owned())
        );
        assert_eq!(
            eval_regexp_replace_function(
                "regexp_replace",
                vec![
                    StoredValue::Text("abc".to_owned()),
                    StoredValue::Text("(.)".to_owned()),
                    StoredValue::Text("\\0".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Text("\\0bc".to_owned())
        );
    }

    #[test]
    fn regexp_replace_checks_output_size_before_returning() {
        let source = "a".repeat(DEFAULT_MAX_STRING_OUTPUT_BYTES + 1);
        let err = eval_regexp_replace_function(
            "regexp_replace",
            vec![
                StoredValue::Text(source),
                StoredValue::Text("^z".to_owned()),
                StoredValue::Text("x".to_owned()),
            ],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
    }

    #[test]
    fn regexp_replace_checks_output_size_during_replacement_expansion() {
        let source = "a".repeat(DEFAULT_MAX_STRING_OUTPUT_BYTES / 2 + 1);
        let err = eval_regexp_replace_function(
            "regexp_replace",
            vec![
                StoredValue::Text(source),
                StoredValue::Text("(a+)".to_owned()),
                StoredValue::Text("\\1\\1".to_owned()),
            ],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
    }

    #[test]
    fn regexp_functions_support_pg_flags_and_reject_global_matches() {
        assert_eq!(
            eval_regexp_replace_function(
                "regexp_replace",
                vec![
                    StoredValue::Text("a\nb".to_owned()),
                    StoredValue::Text("a.b".to_owned()),
                    StoredValue::Text("X".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Text("X".to_owned())
        );
        assert_eq!(
            eval_regexp_replace_function(
                "regexp_replace",
                vec![
                    StoredValue::Text("a\nb".to_owned()),
                    StoredValue::Text(".".to_owned()),
                    StoredValue::Text("X".to_owned()),
                    StoredValue::Text("gp".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Text("X\nX".to_owned())
        );
        assert_eq!(
            eval_regexp_replace_function(
                "regexp_replace",
                vec![
                    StoredValue::Text("a.c".to_owned()),
                    StoredValue::Text("a.c".to_owned()),
                    StoredValue::Text("X".to_owned()),
                    StoredValue::Text("q".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Text("X".to_owned())
        );
        assert_eq!(
            eval_regexp_matches_function(
                "regexp_matches",
                vec![
                    StoredValue::Text("a1 a2".to_owned()),
                    StoredValue::Text("(a\\d)".to_owned()),
                    StoredValue::Text("g".to_owned()),
                ],
            )
            .unwrap_err()
            .to_string(),
            "regexp_matches() does not support the \"global\" option"
        );
    }

    #[test]
    fn regex_predicates_treat_pg_b_escape_as_backspace() {
        assert_eq!(
            eval_regex_predicate_function(
                "__db9_regex_match",
                vec![
                    StoredValue::Text("foo".to_owned()),
                    StoredValue::Text(r"\bfoo\b".to_owned()),
                ],
                false,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(false)
        );
        assert_eq!(
            eval_regex_predicate_function(
                "__db9_regex_match",
                vec![
                    StoredValue::Text("\u{0008}foo\u{0008}".to_owned()),
                    StoredValue::Text(r"\bfoo\b".to_owned()),
                ],
                false,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(true)
        );
    }

    #[test]
    fn regex_predicates_support_pg_word_boundaries() {
        assert_eq!(
            eval_regex_predicate_function(
                "__db9_regex_match",
                vec![
                    StoredValue::Text("foo".to_owned()),
                    StoredValue::Text(r"\mfoo\M".to_owned()),
                ],
                false,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(true)
        );
        assert_eq!(
            eval_regex_predicate_function(
                "__db9_regex_match",
                vec![
                    StoredValue::Text("foo!".to_owned()),
                    StoredValue::Text(r"foo\y".to_owned()),
                ],
                false,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(true)
        );
        assert_eq!(
            eval_regex_predicate_function(
                "__db9_regex_match",
                vec![
                    StoredValue::Text("foo!".to_owned()),
                    StoredValue::Text(r"foo\Y".to_owned()),
                ],
                false,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(false)
        );
    }

    #[test]
    fn regex_predicates_support_pg_lookaround_and_backrefs() {
        assert_eq!(
            eval_regex_predicate_function(
                "__db9_regex_match",
                vec![
                    StoredValue::Text("ab".to_owned()),
                    StoredValue::Text("a(?=b)".to_owned()),
                ],
                false,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(true)
        );
        assert_eq!(
            eval_regex_predicate_function(
                "__db9_regex_match",
                vec![
                    StoredValue::Text("aa".to_owned()),
                    StoredValue::Text(r"(.)\1".to_owned()),
                ],
                false,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(true)
        );
    }

    #[test]
    fn regexp_functions_reject_pg_invalid_rust_regex_syntax() {
        for (pattern, expected) in [
            (
                r"(?i:a)",
                "invalid regular expression: invalid embedded option",
            ),
            (
                r"(?U)a+",
                "invalid regular expression: invalid embedded option",
            ),
            (
                r"\p{L}",
                "invalid regular expression: invalid escape \\ sequence",
            ),
            (
                r"\x{41}",
                "invalid regular expression: invalid escape \\ sequence",
            ),
            (
                r"(?P<x>a)",
                "invalid regular expression: invalid embedded option",
            ),
        ] {
            let err = eval_regex_predicate_function(
                "__db9_regex_match",
                vec![
                    StoredValue::Text("A".to_owned()),
                    StoredValue::Text(pattern.to_owned()),
                ],
                false,
                false,
            )
            .unwrap_err();
            assert_eq!(err.to_string(), expected);
        }
    }

    #[test]
    fn regexp_split_to_array_matches_pg_flag_and_null_semantics() {
        assert_eq!(
            eval_regexp_split_to_array_function(
                "regexp_split_to_array",
                vec![
                    StoredValue::Text("a,b".to_owned()),
                    StoredValue::Text("([".to_owned()),
                    StoredValue::Null,
                ],
            )
            .unwrap(),
            StoredValue::Null
        );
        assert_eq!(
            eval_regexp_split_to_array_function(
                "regexp_split_to_array",
                vec![
                    StoredValue::Text("a,b".to_owned()),
                    StoredValue::Text(",".to_owned()),
                    StoredValue::Text("z".to_owned()),
                ],
            )
            .unwrap_err()
            .to_string(),
            "invalid regular expression option: \"z\""
        );
        assert_eq!(
            eval_regexp_split_to_array_function(
                "regexp_split_to_array",
                vec![
                    StoredValue::Text("ab".to_owned()),
                    StoredValue::Text("a b".to_owned()),
                    StoredValue::Text("g".to_owned()),
                ],
            )
            .unwrap_err()
            .to_string(),
            "regexp_split_to_array() does not support the \"global\" option"
        );
    }

    #[test]
    fn regexp_split_to_array_drops_zero_width_boundary_empties_like_pg() {
        assert_eq!(
            eval_regexp_split_to_array_function(
                "regexp_split_to_array",
                vec![
                    StoredValue::Text("abc".to_owned()),
                    StoredValue::Text("^".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Array(vec![StoredValue::Text("abc".to_owned())])
        );
        assert_eq!(
            eval_regexp_split_to_array_function(
                "regexp_split_to_array",
                vec![
                    StoredValue::Text("abc".to_owned()),
                    StoredValue::Text("$".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Array(vec![StoredValue::Text("abc".to_owned())])
        );
        assert_eq!(
            eval_regexp_split_to_array_function(
                "regexp_split_to_array",
                vec![
                    StoredValue::Text(
                        "a
b"
                        .to_owned()
                    ),
                    StoredValue::Text("^".to_owned()),
                    StoredValue::Text("w".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Array(vec![
                StoredValue::Text(
                    "a
"
                    .to_owned()
                ),
                StoredValue::Text("b".to_owned()),
            ])
        );
    }

    #[test]
    fn regex_cache_evicts_instead_of_permanently_closing() {
        db9_regex_cache().clear();

        for idx in 0..MAX_DB9_REGEX_CACHE_SIZE {
            get_or_compile_db9_regex(&format!("^cached_{idx}$")).unwrap();
        }
        assert_eq!(db9_regex_cache().len(), MAX_DB9_REGEX_CACHE_SIZE);

        let promoted_pattern = "^cached_0$";
        let evicted_pattern = "^cached_1$";
        let hot_pattern = "^late_hot_pattern$";
        get_or_compile_db9_regex(promoted_pattern).unwrap();
        get_or_compile_db9_regex(hot_pattern).unwrap();
        let cache = db9_regex_cache();
        assert!(cache.get_no_promote(&promoted_pattern.to_owned()).is_some());
        assert!(cache.get_no_promote(&hot_pattern.to_owned()).is_some());
        assert!(cache.get_no_promote(&evicted_pattern.to_owned()).is_none());
        assert!(cache.len() <= MAX_DB9_REGEX_CACHE_SIZE);
        drop(cache);

        db9_regex_cache().clear();
    }
}

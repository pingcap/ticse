use super::super::*;

pub(in super::super) fn get_or_compile_db9_regex(pattern: &str) -> Result<::regex::Regex> {
    if let Some(re) = DB9_REGEX_CACHE.get(pattern) {
        return Ok(re.clone());
    }

    let re = ::regex::Regex::new(pattern).map_err(|err| invalid_regular_expression_error(&err))?;
    if DB9_REGEX_CACHE.len() < MAX_DB9_REGEX_CACHE_SIZE {
        DB9_REGEX_CACHE.insert(pattern.to_owned(), re.clone());
    }
    Ok(re)
}

fn summarize_regex_error(err: &regex::Error) -> String {
    let text = err.to_string();
    let last_line = text
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap_or(text.as_str())
        .trim();
    match last_line.strip_prefix("error: ").unwrap_or(last_line) {
        "unclosed group" => "parentheses () not balanced".to_owned(),
        "unclosed character class" => "brackets [] not balanced".to_owned(),
        other => other.to_owned(),
    }
}

fn invalid_regular_expression_error(err: &regex::Error) -> Error {
    Error::Other(format!(
        "invalid regular expression: {}",
        summarize_regex_error(err)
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

fn normalize_pg_regex_inline_flags(
    flags: &str,
    allow_global: bool,
    function_name: &str,
) -> Result<String> {
    let mut case_insensitive = false;
    let mut ignore_whitespace = false;
    for flag in flags.chars() {
        match flag {
            'i' => case_insensitive = true,
            'x' => ignore_whitespace = true,
            'g' if allow_global => {}
            'g' => return Err(unsupported_global_regex_option_error(function_name)),
            _ => return Err(invalid_regex_option_error(flag)),
        }
    }

    let mut inline_flags = String::new();
    if case_insensitive {
        inline_flags.push('i');
    }
    if ignore_whitespace {
        inline_flags.push('x');
    }
    Ok(inline_flags)
}

pub(in super::super) fn regex_arg_text(value: StoredValue) -> Result<Option<String>> {
    match value {
        StoredValue::Null => Ok(None),
        StoredValue::Text(value) => Ok(Some(value)),
        other => Ok(Some(stored_value_to_string(&other)?)),
    }
}

pub(in super::super) fn build_db9_regex(
    pattern: String,
    flags: &str,
    allow_global: bool,
    function_name: &str,
) -> Result<::regex::Regex> {
    let inline_flags = normalize_pg_regex_inline_flags(flags, allow_global, function_name)?;
    let pattern = if inline_flags.is_empty() {
        pattern
    } else {
        format!("(?{inline_flags}){pattern}")
    };
    get_or_compile_db9_regex(&pattern)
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
    let regex = build_db9_regex(pattern, flags, false, function_name)?;
    let matched = regex.is_match(&source);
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
    let regex = build_db9_regex(pattern, &flags, true, function_name)?;
    let result = if flags.contains('g') {
        regex
            .replace_all(&source, replacement.as_str())
            .into_owned()
    } else {
        regex.replace(&source, replacement.as_str()).into_owned()
    };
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
    let regex = build_db9_regex(pattern, &flags, true, function_name)?;
    let Some(captures) = regex.captures(&source) else {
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
    let regex = build_db9_regex(pattern, &flags, false, function_name)?;
    let mut parts: Vec<String> = regex.split(&source).map(|part| part.to_owned()).collect();

    // PostgreSQL suppresses boundary empties from zero-width matches at the
    // start/end of the input while preserving interior zero-width splits.
    if matches!(regex.find(&source), Some(m) if m.start() == 0 && m.end() == 0)
        && matches!(parts.first(), Some(s) if s.is_empty())
    {
        parts.remove(0);
    }
    if matches!(regex.find_iter(&source).last(), Some(m) if m.start() == source.len() && m.end() == source.len())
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
}

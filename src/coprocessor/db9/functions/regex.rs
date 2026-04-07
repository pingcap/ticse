use super::super::*;

pub(in super::super) fn get_or_compile_db9_regex(pattern: &str) -> Result<::regex::Regex> {
    if let Some(re) = DB9_REGEX_CACHE.get(pattern) {
        return Ok(re.clone());
    }

    let re = ::regex::Regex::new(pattern)
        .map_err(|err| Error::Other(format!("Invalid regex pattern: {err}")))?;
    if DB9_REGEX_CACHE.len() < MAX_DB9_REGEX_CACHE_SIZE {
        DB9_REGEX_CACHE.insert(pattern.to_owned(), re.clone());
    }
    Ok(re)
}

pub(in super::super) fn regex_arg_text(value: StoredValue) -> Result<Option<String>> {
    match value {
        StoredValue::Null => Ok(None),
        StoredValue::Text(value) => Ok(Some(value)),
        other => Ok(Some(stored_value_to_string(&other)?)),
    }
}

pub(in super::super) fn build_db9_regex(pattern: String, flags: &str) -> Result<::regex::Regex> {
    let pattern = if flags.contains('i') {
        format!("(?i){pattern}")
    } else {
        pattern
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
    let regex = build_db9_regex(pattern, flags)?;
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
        StoredValue::Null => String::new(),
        StoredValue::Text(value) => value,
        other => stored_value_to_string(&other)?,
    };
    let flags = match iter.next() {
        Some(StoredValue::Text(value)) => value,
        Some(_) | None => String::new(),
    };
    let regex = build_db9_regex(pattern, &flags)?;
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
        Some(_) | None => String::new(),
    };
    let regex = build_db9_regex(pattern, &flags)?;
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
        return Ok(StoredValue::Array(vec![StoredValue::Text(source)]));
    };
    let flags = match iter.next() {
        Some(StoredValue::Text(value)) => value,
        Some(_) | None => String::new(),
    };
    let regex = build_db9_regex(pattern, &flags)?;
    Ok(StoredValue::Array(
        regex
            .split(&source)
            .map(|part| StoredValue::Text(part.to_owned()))
            .collect(),
    ))
}

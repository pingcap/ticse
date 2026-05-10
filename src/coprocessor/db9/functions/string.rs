use super::super::*;

pub(in super::super) fn eval_concat_function(args: Vec<StoredValue>) -> Result<StoredValue> {
    let mut result = String::new();
    for value in args {
        match value {
            StoredValue::Null => {}
            StoredValue::Text(text) => append_checked(&mut result, &text)?,
            other => append_checked(&mut result, &stored_value_to_string(&other)?)?,
        }
    }
    Ok(StoredValue::Text(result))
}

pub(in super::super) fn eval_concat_ws_function(args: Vec<StoredValue>) -> Result<StoredValue> {
    let mut iter = args.into_iter();
    let separator = match iter.next() {
        Some(StoredValue::Text(value)) => value,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(other) => stored_value_to_string(&other)?,
        None => String::new(),
    };

    let mut result = String::new();
    let mut first = true;
    for value in iter {
        let rendered = match value {
            StoredValue::Null => continue,
            StoredValue::Text(text) => text,
            other => stored_value_to_string(&other)?,
        };
        if !first {
            append_checked(&mut result, &separator)?;
        }
        append_checked(&mut result, &rendered)?;
        first = false;
    }

    Ok(StoredValue::Text(result))
}

pub(in super::super) fn eval_left_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let len = match iter.next().unwrap() {
        StoredValue::Int32(value) => i64::from(value),
        StoredValue::Int64(value) => value,
        _ => return Ok(StoredValue::Null),
    };

    Ok(StoredValue::Text(if len >= 0 {
        text.chars()
            .take(usize::try_from(len).unwrap_or(usize::MAX))
            .collect()
    } else {
        let trim = usize::try_from(len.unsigned_abs()).unwrap_or(usize::MAX);
        let char_count = text.chars().count();
        let keep = char_count.saturating_sub(trim);
        text.chars().take(keep).collect()
    }))
}

pub(in super::super) fn eval_right_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let len = match iter.next().unwrap() {
        StoredValue::Int32(value) => i64::from(value),
        StoredValue::Int64(value) => value,
        _ => return Ok(StoredValue::Null),
    };

    let char_count = text.chars().count();
    let start = if len >= 0 {
        let len = usize::try_from(len).unwrap_or(usize::MAX);
        char_count.saturating_sub(len)
    } else {
        usize::try_from(len.unsigned_abs())
            .unwrap_or(usize::MAX)
            .min(char_count)
    };
    Ok(StoredValue::Text(text.chars().skip(start).collect()))
}

pub(in super::super) fn eval_trim_function(
    function_name: &str,
    args: Vec<StoredValue>,
    side: TrimSide,
) -> Result<StoredValue> {
    if !(1..=2).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 1 or 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let value = iter.next().unwrap();
    let chars_to_trim = iter.next();

    let StoredValue::Text(text) = value else {
        return Ok(StoredValue::Null);
    };

    let char_set = match chars_to_trim {
        None => None,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(StoredValue::Text(chars)) => {
            Some(chars.chars().collect::<std::collections::HashSet<_>>())
        }
        Some(_) => return Ok(StoredValue::Null),
    };

    let trimmed = match (side, char_set) {
        (TrimSide::Both, Some(char_set)) => text.trim_matches(|c| char_set.contains(&c)).to_owned(),
        (TrimSide::Leading, Some(char_set)) => text
            .trim_start_matches(|c| char_set.contains(&c))
            .to_owned(),
        (TrimSide::Trailing, Some(char_set)) => {
            text.trim_end_matches(|c| char_set.contains(&c)).to_owned()
        }
        (TrimSide::Both, None) => text.trim_matches(' ').to_owned(),
        (TrimSide::Leading, None) => text.trim_start_matches(' ').to_owned(),
        (TrimSide::Trailing, None) => text.trim_end_matches(' ').to_owned(),
    };

    Ok(StoredValue::Text(trimmed))
}

pub(in super::super) fn eval_pad_function(
    function_name: &str,
    args: Vec<StoredValue>,
    side: PadSide,
) -> Result<StoredValue> {
    if !(2..=3).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 or 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let len = match iter.next().unwrap() {
        StoredValue::Int32(value) => value.max(0) as usize,
        StoredValue::Int64(value) => usize::try_from(value.max(0)).unwrap_or(usize::MAX),
        _ => return Ok(StoredValue::Null),
    };
    let fill = match iter.next() {
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(StoredValue::Text(value)) => value,
        Some(_) | None => " ".to_owned(),
    };

    let char_count = text.chars().count();
    if char_count >= len {
        let byte_len: usize = text.chars().take(len).map(|ch| ch.len_utf8()).sum();
        check_output_byte_size(byte_len)?;
        return Ok(StoredValue::Text(text.chars().take(len).collect()));
    }

    let fill_chars: Vec<char> = fill.chars().collect();
    if fill_chars.is_empty() {
        return Ok(StoredValue::Text(text));
    }

    let needed = len - char_count;
    check_pad_output_size(text.len(), needed, &fill, &fill_chars)?;

    let mut padding = String::new();
    for idx in 0..needed {
        padding.push(fill_chars[idx % fill_chars.len()]);
    }

    let result = match side {
        PadSide::Left => format!("{padding}{text}"),
        PadSide::Right => format!("{text}{padding}"),
    };
    Ok(StoredValue::Text(result))
}

pub(in super::super) fn eval_substring_function(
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
    let value = iter.next().unwrap();
    let from_value = iter.next().unwrap();
    let for_value = iter.next();

    match value {
        StoredValue::Text(text) => {
            if matches!(from_value, StoredValue::Text(_)) && for_value.is_none() {
                return Err(Error::Other(format!(
                    "DB9 function '{}' regex mode is not supported yet",
                    function_name
                )));
            }

            let start = match substring_position_arg(&from_value)? {
                Some(value) => value,
                None => return Ok(StoredValue::Null),
            };
            let len = match for_value {
                Some(StoredValue::Null) => return Ok(StoredValue::Null),
                Some(StoredValue::Int32(value)) => Some(i64::from(value)),
                Some(StoredValue::Int64(value)) => Some(value),
                Some(other) => {
                    return Err(Error::Other(format!(
                        "DB9 substring length must be integer, got {}",
                        other.kind_name()
                    )));
                }
                None => None,
            };
            if matches!(len, Some(value) if value < 0) {
                return Err(Error::Other(
                    "negative substring length not allowed".to_owned(),
                ));
            }

            Ok(StoredValue::Text(substring_text_positional(
                &text, start, len,
            )))
        }
        StoredValue::Bytes(bytes) => {
            let start = match substring_position_arg(&from_value)? {
                Some(value) => value,
                None => return Ok(StoredValue::Null),
            };
            let len = match for_value {
                Some(StoredValue::Null) => return Ok(StoredValue::Null),
                Some(StoredValue::Int32(value)) => Some(i64::from(value)),
                Some(StoredValue::Int64(value)) => Some(value),
                Some(other) => {
                    return Err(Error::Other(format!(
                        "DB9 substring length must be integer, got {}",
                        other.kind_name()
                    )));
                }
                None => None,
            };
            if matches!(len, Some(value) if value < 0) {
                return Err(Error::Other(
                    "negative substring length not allowed".to_owned(),
                ));
            }
            Ok(StoredValue::Bytes(substring_bytes_positional(
                bytes, start, len,
            )))
        }
        _ => Ok(StoredValue::Null),
    }
}

pub(in super::super) fn eval_repeat_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let count = match iter.next().unwrap() {
        StoredValue::Int32(value) => value.max(0) as usize,
        StoredValue::Int64(value) => usize::try_from(value.max(0)).unwrap_or(usize::MAX),
        _ => return Ok(StoredValue::Null),
    };
    let output_len = text.len().saturating_mul(count);
    check_output_byte_size(output_len)?;
    Ok(StoredValue::Text(text.repeat(count)))
}

pub(in super::super) fn substring_position_arg(value: &StoredValue) -> Result<Option<i64>> {
    match value {
        StoredValue::Null => Ok(None),
        StoredValue::Int32(value) => Ok(Some(i64::from(*value))),
        StoredValue::Int64(value) => Ok(Some(*value)),
        StoredValue::Text(_) => Err(Error::Other(
            "DB9 substring regex mode is not supported yet".to_owned(),
        )),
        other => Err(Error::Other(format!(
            "DB9 substring position must be integer, got {}",
            other.kind_name()
        ))),
    }
}

fn substring_text_positional(text: &str, start: i64, len: Option<i64>) -> String {
    let start_idx = if start <= 1 {
        0
    } else {
        usize::try_from(start.saturating_sub(1)).unwrap_or(usize::MAX)
    };

    match len {
        Some(len) if len <= 0 => String::new(),
        Some(len) if start <= 0 => {
            let adjusted = len.saturating_add(start).saturating_sub(1);
            if adjusted <= 0 {
                String::new()
            } else {
                text.chars()
                    .take(usize::try_from(adjusted).unwrap_or(usize::MAX))
                    .collect()
            }
        }
        Some(len) => text
            .chars()
            .skip(start_idx)
            .take(usize::try_from(len).unwrap_or(usize::MAX))
            .collect(),
        None => text.chars().skip(start_idx).collect(),
    }
}

fn substring_bytes_positional(mut bytes: Vec<u8>, start: i64, count: Option<i64>) -> Vec<u8> {
    let start_idx = if start <= 1 {
        0usize
    } else {
        usize::try_from(start - 1).unwrap_or(usize::MAX)
    };
    if start_idx >= bytes.len() {
        bytes.clear();
        return bytes;
    }

    let mut end = bytes.len();
    if let Some(count) = count {
        let count = if start <= 0 {
            count.saturating_add(start).saturating_sub(1).max(0) as usize
        } else {
            count.max(0) as usize
        };
        end = start_idx.saturating_add(count).min(bytes.len());
    }

    bytes.truncate(end);
    if start_idx > 0 {
        bytes.drain(..start_idx);
    }
    bytes
}

pub(in super::super) fn eval_strpos_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let haystack = iter.next().unwrap();
    let needle = iter.next().unwrap();

    let StoredValue::Text(haystack) = haystack else {
        return Ok(StoredValue::Null);
    };
    let StoredValue::Text(needle) = needle else {
        return Ok(StoredValue::Null);
    };

    match haystack.find(&needle) {
        Some(pos) => Ok(StoredValue::Int32(
            (haystack[..pos].chars().count() + 1) as i32,
        )),
        None => Ok(StoredValue::Int32(0)),
    }
}

pub(in super::super) fn eval_replace_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 3 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let from = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        _ => return Ok(StoredValue::Text(text)),
    };
    let to = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        _ => String::new(),
    };

    if from.is_empty() {
        return Ok(StoredValue::Text(text));
    }

    let mut out = String::new();
    let mut last_end = 0usize;
    for (matched_start, _) in text.match_indices(&from) {
        append_checked(&mut out, &text[last_end..matched_start])?;
        append_checked(&mut out, &to)?;
        last_end = matched_start + from.len();
    }
    append_checked(&mut out, &text[last_end..])?;
    Ok(StoredValue::Text(out))
}

fn append_checked(out: &mut String, value: &str) -> Result<()> {
    check_output_byte_size(out.len().saturating_add(value.len()))?;
    out.push_str(value);
    Ok(())
}

pub(in super::super) fn eval_reverse_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| match value {
        StoredValue::Text(text) => Ok(StoredValue::Text(text.chars().rev().collect())),
        _ => Ok(StoredValue::Null),
    })
}

pub(in super::super) fn eval_initcap_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| match value {
        StoredValue::Text(text) => {
            let mut result = String::with_capacity(text.len());
            let mut capitalize_next = true;
            for ch in text.chars() {
                if ch.is_whitespace() || !ch.is_alphanumeric() {
                    capitalize_next = true;
                    push_char_checked(&mut result, ch)?;
                } else if capitalize_next {
                    push_case_mapping_checked(&mut result, ch.to_uppercase())?;
                    capitalize_next = false;
                } else {
                    push_case_mapping_checked(&mut result, ch.to_lowercase())?;
                }
            }
            Ok(StoredValue::Text(result))
        }
        _ => Ok(StoredValue::Null),
    })
}

fn push_case_mapping_checked(out: &mut String, mapping: impl Iterator<Item = char>) -> Result<()> {
    for mapped in mapping {
        push_char_checked(out, mapped)?;
    }
    Ok(())
}

pub(in super::super) fn eval_ascii_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| match value {
        StoredValue::Text(text) => Ok(text
            .chars()
            .next()
            .map(|ch| StoredValue::Int32(ch as i32))
            .unwrap_or(StoredValue::Int32(0))),
        _ => Ok(StoredValue::Null),
    })
}

pub(in super::super) fn eval_chr_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| match value {
        StoredValue::Int32(code) => chr_from_code(i64::from(code)),
        StoredValue::Int64(code) => chr_from_code(code),
        _ => Ok(StoredValue::Null),
    })
}

fn chr_from_code(code: i64) -> Result<StoredValue> {
    if code < 0 {
        return Err(Error::Other("character number must be positive".to_owned()));
    }
    if code == 0 {
        return Err(Error::Other("null character not permitted".to_owned()));
    }

    let codepoint = u32::try_from(code).map_err(|_| {
        Error::Other(format!(
            "requested character too large for encoding: {code}"
        ))
    })?;
    if codepoint > 0x10FFFF {
        return Err(Error::Other(format!(
            "requested character too large for encoding: {code}"
        )));
    }
    let ch = char::from_u32(codepoint).ok_or_else(|| {
        Error::Other(format!(
            "requested character not valid for encoding: {code}"
        ))
    })?;
    Ok(StoredValue::Text(ch.to_string()))
}

pub(in super::super) fn eval_split_part_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 3 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let StoredValue::Text(delimiter) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let field_num = match iter.next().unwrap() {
        StoredValue::Int32(value) => i64::from(value),
        StoredValue::Int64(value) => value,
        _ => return Ok(StoredValue::Null),
    };
    Ok(StoredValue::Text(split_part_impl(
        &text, &delimiter, field_num,
    )?))
}

pub(in super::super) fn split_part_impl(
    text: &str,
    delimiter: &str,
    field_num: i64,
) -> Result<String> {
    if field_num == 0 {
        return Err(Error::Other("field position must not be zero".to_owned()));
    }
    if delimiter.is_empty() {
        return Ok(if field_num.abs() == 1 {
            text.to_owned()
        } else {
            String::new()
        });
    }

    let parts: Vec<&str> = text.split(delimiter).collect();
    let index = if field_num > 0 {
        field_num - 1
    } else {
        // PostgreSQL 14+ supports negative field positions from the end.
        parts.len() as i64 + field_num
    };
    Ok(if index < 0 {
        String::new()
    } else {
        parts.get(index as usize).copied().unwrap_or("").to_owned()
    })
}

pub(in super::super) fn eval_translate_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 3 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let from = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        _ => return Ok(StoredValue::Text(text)),
    };
    let to = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        _ => String::new(),
    };

    let from_chars: Vec<char> = from.chars().collect();
    let to_chars: Vec<char> = to.chars().collect();
    let mut result = String::new();
    for ch in text.chars() {
        if let Some(position) = from_chars.iter().position(|candidate| *candidate == ch) {
            if let Some(replacement) = to_chars.get(position).copied() {
                push_char_checked(&mut result, replacement)?;
            }
        } else {
            push_char_checked(&mut result, ch)?;
        }
    }
    Ok(StoredValue::Text(result))
}

pub(in super::super) fn eval_quote_ident_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    let value = match args.as_slice() {
        [StoredValue::Text(text)] => text.as_str(),
        [StoredValue::Null] => return Ok(StoredValue::Null),
        [other] => {
            return Err(Error::Other(format!(
                "function {}({}) does not exist",
                function_name,
                stored_value_pg_display_name(other)
            )));
        }
        _ => {
            return Err(Error::Other(format!(
                "DB9 function '{}' expects 1 arg, got {}",
                function_name,
                args.len()
            )));
        }
    };
    Ok(StoredValue::Text(quote_ident_string(value)?))
}

pub(in super::super) fn eval_quote_literal_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    let value = match args.as_slice() {
        [StoredValue::Null] => return Ok(StoredValue::Null),
        [StoredValue::Text(text)] => quote_literal_string(text)?,
        [other] => quote_literal_string(&stored_value_to_string(other)?)?,
        _ => {
            return Err(Error::Other(format!(
                "DB9 function '{}' expects 1 arg, got {}",
                function_name,
                args.len()
            )));
        }
    };
    Ok(StoredValue::Text(value))
}

pub(in super::super) fn eval_quote_nullable_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    let value = match args.as_slice() {
        [] | [StoredValue::Null] => "NULL".to_owned(),
        [StoredValue::Text(text)] => quote_literal_string(text)?,
        [other] => quote_literal_string(&stored_value_to_string(other)?)?,
        _ => {
            return Err(Error::Other(format!(
                "DB9 function '{}' expects 1 arg, got {}",
                function_name,
                args.len()
            )));
        }
    };
    Ok(StoredValue::Text(value))
}

pub(in super::super) fn db9_like_match(
    source: &str,
    pattern: &str,
    escape_char: Option<char>,
    case_insensitive: bool,
) -> Result<bool> {
    db9_like_match_impl(source, pattern, escape_char, case_insensitive)
}

fn db9_like_char_eq(left: char, right: char, case_insensitive: bool) -> bool {
    if left == right {
        return true;
    }
    if !case_insensitive {
        return false;
    }
    simple_unicode_lower_char(left) == simple_unicode_lower_char(right)
}

pub(in super::super) fn db9_like_match_impl(
    source: &str,
    pattern: &str,
    escape_char: Option<char>,
    case_insensitive: bool,
) -> Result<bool> {
    #[inline]
    fn next_char_at(value: &str, idx: usize) -> Option<(char, usize)> {
        let ch = value[idx..].chars().next()?;
        Some((ch, idx + ch.len_utf8()))
    }

    let mut source_idx = 0usize;
    let mut pattern_idx = 0usize;
    let mut backtrack_pattern: Option<usize> = None;
    let mut backtrack_source = 0usize;

    while source_idx < source.len() {
        if pattern_idx < pattern.len() {
            let (pattern_ch, pattern_next) =
                next_char_at(pattern, pattern_idx).expect("pattern_idx < len");

            if escape_char.is_some_and(|escape| pattern_ch == escape) {
                let Some((literal, pattern_after)) = next_char_at(pattern, pattern_next) else {
                    return Err(Error::Other(
                        "LIKE pattern must not end with escape character".to_owned(),
                    ));
                };
                if let Some((source_ch, source_next)) = next_char_at(source, source_idx) {
                    if db9_like_char_eq(source_ch, literal, case_insensitive) {
                        source_idx = source_next;
                        pattern_idx = pattern_after;
                        continue;
                    }
                }
            } else if pattern_ch == '%' {
                let mut pattern_after = pattern_next;
                while pattern_after < pattern.len() {
                    let (next_pattern_ch, next_next) =
                        next_char_at(pattern, pattern_after).expect("pattern_after < len");
                    if next_pattern_ch != '%' {
                        break;
                    }
                    pattern_after = next_next;
                }
                backtrack_pattern = Some(pattern_after);
                backtrack_source = source_idx;
                pattern_idx = pattern_after;
                continue;
            } else if pattern_ch == '_' {
                if let Some((_source_ch, source_next)) = next_char_at(source, source_idx) {
                    source_idx = source_next;
                    pattern_idx = pattern_next;
                    continue;
                }
            } else if let Some((source_ch, source_next)) = next_char_at(source, source_idx) {
                if db9_like_char_eq(source_ch, pattern_ch, case_insensitive) {
                    source_idx = source_next;
                    pattern_idx = pattern_next;
                    continue;
                }
            }
        }

        if let Some(pattern_after_percent) = backtrack_pattern {
            if backtrack_source < source.len() {
                let (_source_ch, source_next) =
                    next_char_at(source, backtrack_source).expect("backtrack_source < len");
                backtrack_source = source_next;
                source_idx = backtrack_source;
                pattern_idx = pattern_after_percent;
                continue;
            }
        }

        return Ok(false);
    }

    while pattern_idx < pattern.len() {
        let (pattern_ch, pattern_next) = next_char_at(pattern, pattern_idx).expect("pattern_idx");
        if escape_char.is_some_and(|escape| pattern_ch == escape) {
            return Ok(false);
        }
        if pattern_ch == '%' {
            pattern_idx = pattern_next;
            continue;
        }
        return Ok(false);
    }

    Ok(true)
}

pub(in super::super) fn eval_like_function(
    function_name: &str,
    args: Vec<StoredValue>,
    case_insensitive: bool,
    negate: bool,
) -> Result<StoredValue> {
    if !(2..=3).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 or 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let source = super::regex::regex_arg_text(iter.next().unwrap())?;
    let Some(pattern) = super::regex::regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    // PostgreSQL raises `invalid escape string` for malformed ESCAPE values
    // even when the source input is NULL, but still lets a NULL pattern
    // short-circuit.
    let escape_char = match iter.next() {
        None => Some('\\'),
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(StoredValue::Text(value)) => {
            if value.chars().count() > 1 {
                return Err(Error::Other("invalid escape string".to_owned()));
            }
            value.chars().next()
        }
        Some(other) => {
            let value = stored_value_to_string(&other)?;
            if value.chars().count() > 1 {
                return Err(Error::Other("invalid escape string".to_owned()));
            }
            value.chars().next()
        }
    };
    let Some(source) = source else {
        return Ok(StoredValue::Null);
    };
    let matched = db9_like_match(&source, &pattern, escape_char, case_insensitive)?;
    Ok(StoredValue::Boolean(if negate {
        !matched
    } else {
        matched
    }))
}

pub(in super::super) fn eval_overlay_function(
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
    let base = iter.next().unwrap();
    let placing = iter.next().unwrap();
    let start = match iter.next().unwrap() {
        StoredValue::Int32(value) => i64::from(value),
        StoredValue::Int64(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires integer start argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };
    let count = match iter.next() {
        Some(StoredValue::Int32(value)) => Some(i64::from(value)),
        Some(StoredValue::Int64(value)) => Some(value),
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires integer count argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
        None => None,
    };
    // PostgreSQL reports "negative substring length" for non-positive start
    // positions and negative counts here instead of clamping them.
    if start <= 0 || count.is_some_and(|value| value < 0) {
        return Err(Error::Other(
            "negative substring length not allowed".to_owned(),
        ));
    }

    match (base, placing) {
        (StoredValue::Null, _) | (_, StoredValue::Null) => Ok(StoredValue::Null),
        (StoredValue::Text(base), StoredValue::Text(placing)) => {
            let replacement_len = i64::try_from(placing.chars().count()).unwrap_or(i64::MAX);
            let count = count.unwrap_or(replacement_len);
            let suffix_start = overlay_suffix_start(start, count)?;
            let prefix = substring_text_positional(&base, 1, Some(start.saturating_sub(1)));
            let suffix = substring_text_positional(&base, suffix_start, None);
            let output_len = prefix
                .len()
                .saturating_add(placing.len())
                .saturating_add(suffix.len());
            check_output_byte_size(output_len)?;
            let mut result = String::with_capacity(output_len);
            result.push_str(&prefix);
            result.push_str(&placing);
            result.push_str(&suffix);
            Ok(StoredValue::Text(result))
        }
        (StoredValue::Bytes(base), StoredValue::Bytes(placing)) => Ok(StoredValue::Bytes(
            overlay_bytes(base, &placing, start, count)?,
        )),
        _ => Ok(StoredValue::Null),
    }
}

fn overlay_bytes(base: Vec<u8>, placing: &[u8], start: i64, count: Option<i64>) -> Result<Vec<u8>> {
    // PostgreSQL reports "negative substring length" for non-positive start
    // positions and negative counts here instead of clamping them.
    if start <= 0 || count.is_some_and(|value| value < 0) {
        return Err(Error::Other(
            "negative substring length not allowed".to_owned(),
        ));
    }

    let replacement_len = i64::try_from(placing.len()).unwrap_or(i64::MAX);
    let count = count.unwrap_or(replacement_len);
    let suffix_start = overlay_suffix_start(start, count)?;
    let prefix_len = usize::try_from(start.saturating_sub(1))
        .unwrap_or(usize::MAX)
        .min(base.len());
    let suffix_idx = if suffix_start <= 1 {
        0usize
    } else {
        usize::try_from(suffix_start.saturating_sub(1)).unwrap_or(usize::MAX)
    };
    let suffix = if suffix_idx >= base.len() {
        &[][..]
    } else {
        &base[suffix_idx..]
    };
    let output_len = prefix_len
        .saturating_add(placing.len())
        .saturating_add(suffix.len());
    check_output_byte_size(output_len)?;

    let mut out = Vec::with_capacity(output_len);
    out.extend_from_slice(&base[..prefix_len]);
    out.extend_from_slice(placing);
    out.extend_from_slice(suffix);
    Ok(out)
}

fn overlay_suffix_start(start: i64, count: i64) -> Result<i64> {
    let start =
        i32::try_from(start).map_err(|_| Error::Other("integer out of range".to_owned()))?;
    let count =
        i32::try_from(count).map_err(|_| Error::Other("integer out of range".to_owned()))?;
    let suffix_start = start
        .checked_add(count)
        .ok_or_else(|| Error::Other("integer out of range".to_owned()))?;
    Ok(i64::from(suffix_start))
}

pub(in super::super) fn eval_format_function(args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.is_empty() {
        return Ok(StoredValue::Null);
    }

    let format_string = match &args[0] {
        StoredValue::Text(value) => value.clone(),
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(other)?,
    };
    let format_args = &args[1..];
    let mut next_arg_index = 0usize;
    let mut out = String::with_capacity(format_string.len() + format_args.len() * 8);
    let chars: Vec<char> = format_string.chars().collect();
    let mut idx = 0usize;

    while idx < chars.len() {
        if chars[idx] != '%' {
            push_char_checked(&mut out, chars[idx])?;
            idx += 1;
            continue;
        }

        idx += 1;
        if idx >= chars.len() {
            return Err(Error::Other(
                "unterminated format() type specifier".to_owned(),
            ));
        }
        if chars[idx] == '%' {
            push_char_checked(&mut out, '%')?;
            idx += 1;
            continue;
        }

        let mut positional = None;
        let positional_start = idx;
        while idx < chars.len() && chars[idx].is_ascii_digit() {
            idx += 1;
        }
        if idx < chars.len() && chars[idx] == '$' && idx > positional_start {
            let argument_index =
                chars[positional_start..idx]
                    .iter()
                    .try_fold(0usize, |acc, &c| {
                        acc.checked_mul(10)
                            .and_then(|value| value.checked_add(c.to_digit(10).unwrap() as usize))
                            .ok_or_else(|| {
                                Error::Other("invalid format() argument index".to_owned())
                            })
                    })?;
            if argument_index == 0 {
                return Err(Error::Other(
                    "format() argument index starts at 1".to_owned(),
                ));
            }
            positional = Some(argument_index - 1);
            idx += 1;
        } else {
            idx = positional_start;
        }

        let mut left_align = false;
        if idx < chars.len() && chars[idx] == '-' {
            left_align = true;
            idx += 1;
        }

        let mut dynamic_width = false;
        let mut dynamic_width_position = None;
        let width = if idx < chars.len() && chars[idx] == '*' {
            dynamic_width = true;
            idx += 1;
            let width_position_start = idx;
            while idx < chars.len() && chars[idx].is_ascii_digit() {
                idx += 1;
            }
            if idx < chars.len() && chars[idx] == '$' && idx > width_position_start {
                let width_index: usize = chars[width_position_start..idx]
                    .iter()
                    .collect::<String>()
                    .parse()
                    .map_err(|_| Error::Other("invalid format() width".to_owned()))?;
                if width_index == 0 {
                    return Err(Error::Other(
                        "format() argument index starts at 1".to_owned(),
                    ));
                }
                dynamic_width_position = Some(width_index - 1);
                idx += 1;
            }
            None
        } else {
            let width_start = idx;
            while idx < chars.len() && chars[idx].is_ascii_digit() {
                idx += 1;
            }
            if idx > width_start {
                Some(
                    chars[width_start..idx]
                        .iter()
                        .collect::<String>()
                        .parse::<usize>()
                        .map_err(|_| Error::Other("invalid format() width".to_owned()))?,
                )
            } else {
                None
            }
        };

        if idx < chars.len() && chars[idx] == '.' {
            return Err(format_specifier_error('.'));
        }
        if idx >= chars.len() {
            return Err(Error::Other(
                "unterminated format() type specifier".to_owned(),
            ));
        }

        let specifier = chars[idx];
        idx += 1;
        if !matches!(specifier, 's' | 'I' | 'L') {
            return Err(format_specifier_error(specifier));
        }

        let mut width = width;
        if dynamic_width {
            let width_index = match dynamic_width_position {
                Some(value) => {
                    next_arg_index = next_arg_index.max(value.saturating_add(1));
                    value
                }
                None => {
                    let value = next_arg_index;
                    next_arg_index += 1;
                    value
                }
            };
            let width_arg = format_args
                .get(width_index)
                .ok_or_else(|| Error::Other("too few arguments for format()".to_owned()))?;
            let mut width_value = format_width_arg(width_arg)?;
            if width_value < 0 {
                left_align = true;
                width_value = width_value
                    .checked_neg()
                    .ok_or_else(|| Error::Other("invalid format() width".to_owned()))?;
            }
            width = Some(
                usize::try_from(width_value)
                    .map_err(|_| Error::Other("invalid format() width".to_owned()))?,
            );
        }

        let argument_index = match positional {
            Some(value) => {
                // PostgreSQL resets the implicit cursor after the value
                // argument, even if a positional width argument was consumed.
                next_arg_index = value.saturating_add(1);
                value
            }
            None => {
                let value = next_arg_index;
                next_arg_index += 1;
                value
            }
        };
        let argument = format_args
            .get(argument_index)
            .ok_or_else(|| Error::Other("too few arguments for format()".to_owned()))?;
        let mut rendered = format_argument(argument, specifier)?;

        if let Some(width) = width {
            let rendered_len = rendered.chars().take(width).count();
            if rendered_len < width {
                let padding_len = width - rendered_len;
                let padded_len = rendered.len().saturating_add(padding_len);
                check_output_byte_size(out.len().saturating_add(padded_len))?;
                let padding = " ".repeat(padding_len);
                if left_align {
                    rendered.push_str(&padding);
                } else {
                    let mut padded = String::with_capacity(padded_len);
                    padded.push_str(&padding);
                    padded.push_str(&rendered);
                    rendered = padded;
                }
            } else {
                check_output_byte_size(out.len().saturating_add(rendered.len()))?;
            }
        } else {
            check_output_byte_size(out.len().saturating_add(rendered.len()))?;
        }

        push_str_checked(&mut out, &rendered)?;
    }

    Ok(StoredValue::Text(out))
}

fn format_width_arg(value: &StoredValue) -> Result<i64> {
    match value {
        StoredValue::Int32(value) => Ok(i64::from(*value)),
        StoredValue::Int64(value) => Ok(*value),
        _ => Err(Error::Other(
            "format() width argument must be integer".to_owned(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pg18_string_value_edge_cases() {
        assert_eq!(
            eval_left_function(
                "left",
                vec![StoredValue::Text("AbC".into()), StoredValue::Int32(-1)]
            )
            .unwrap(),
            StoredValue::Text("Ab".into())
        );
        assert_eq!(
            eval_right_function(
                "right",
                vec![StoredValue::Text("AbC".into()), StoredValue::Int32(-1)]
            )
            .unwrap(),
            StoredValue::Text("bC".into())
        );
        assert_eq!(
            eval_substring_function(
                "substring",
                vec![
                    StoredValue::Text("abc".into()),
                    StoredValue::Int32(0),
                    StoredValue::Int32(3),
                ],
            )
            .unwrap(),
            StoredValue::Text("ab".into())
        );
        assert_eq!(
            eval_substring_function(
                "substring",
                vec![
                    StoredValue::Text("abc".into()),
                    StoredValue::Int32(-1),
                    StoredValue::Int32(4),
                ],
            )
            .unwrap(),
            StoredValue::Text("ab".into())
        );
        let overlay_negative_count_err = eval_overlay_function(
            "overlay",
            vec![
                StoredValue::Text("abcdef".into()),
                StoredValue::Text("Z".into()),
                StoredValue::Int32(2),
                StoredValue::Int32(-1),
            ],
        )
        .unwrap_err();
        assert_eq!(
            overlay_negative_count_err.to_string(),
            "negative substring length not allowed"
        );
        assert_eq!(
            eval_replace_function(
                "replace",
                vec![
                    StoredValue::Text("abc".into()),
                    StoredValue::Text(String::new()),
                    StoredValue::Text("x".into()),
                ],
            )
            .unwrap(),
            StoredValue::Text("abc".into())
        );
        assert_eq!(
            eval_like_function(
                "__db9_ilike",
                vec![
                    StoredValue::Text("x_".into()),
                    StoredValue::Text("xA_".into()),
                    StoredValue::Text("A".into()),
                ],
                true,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(true)
        );
        assert_eq!(
            eval_trim_function(
                "trim",
                vec![StoredValue::Text("\tabc\t".into())],
                TrimSide::Both,
            )
            .unwrap(),
            StoredValue::Text("\tabc\t".into())
        );
        assert_eq!(
            eval_trim_function(
                "ltrim",
                vec![StoredValue::Text("\tabc".into())],
                TrimSide::Leading,
            )
            .unwrap(),
            StoredValue::Text("\tabc".into())
        );
        assert_eq!(
            eval_trim_function(
                "rtrim",
                vec![StoredValue::Text("abc\t".into())],
                TrimSide::Trailing,
            )
            .unwrap(),
            StoredValue::Text("abc\t".into())
        );
        assert_eq!(
            eval_format_function(vec![
                StoredValue::Text("|%*s|%-*s|".into()),
                StoredValue::Int32(3),
                StoredValue::Text("x".into()),
                StoredValue::Int32(4),
                StoredValue::Text("y".into()),
            ])
            .unwrap(),
            StoredValue::Text("|  x|y   |".into())
        );
        assert_eq!(
            eval_format_function(vec![
                StoredValue::Text("|%1$*2$s|".into()),
                StoredValue::Text("x".into()),
                StoredValue::Int32(3),
            ])
            .unwrap(),
            StoredValue::Text("|  x|".into())
        );
        assert_eq!(
            eval_format_function(vec![
                StoredValue::Text("%1$s|%s".into()),
                StoredValue::Text("x".into()),
                StoredValue::Text("y".into()),
                StoredValue::Text("z".into()),
            ])
            .unwrap(),
            StoredValue::Text("x|y".into())
        );
        assert_eq!(
            eval_format_function(vec![
                StoredValue::Text("%2$s|%s".into()),
                StoredValue::Text("x".into()),
                StoredValue::Text("y".into()),
                StoredValue::Text("z".into()),
            ])
            .unwrap(),
            StoredValue::Text("y|z".into())
        );
        assert_eq!(
            eval_format_function(vec![
                StoredValue::Text("|%1$*2$s|%s|".into()),
                StoredValue::Text("x".into()),
                StoredValue::Int32(3),
                StoredValue::Text("y".into()),
            ])
            .unwrap(),
            StoredValue::Text("|  x|3|".into())
        );
        let too_large_width = MAX_STRING_OUTPUT_BYTES + 1;
        let err = eval_format_function(vec![
            StoredValue::Text(format!("%{too_large_width}s")),
            StoredValue::Text("x".into()),
        ])
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        let err = eval_format_function(vec![
            StoredValue::Text("%*s".into()),
            StoredValue::Int64(i64::try_from(too_large_width).unwrap()),
            StoredValue::Text("x".into()),
        ])
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        let err = eval_repeat_function(
            "repeat",
            vec![
                StoredValue::Text("x".into()),
                StoredValue::Int64(i64::try_from(too_large_width).unwrap()),
            ],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        let err = eval_pad_function(
            "lpad",
            vec![
                StoredValue::Text("x".into()),
                StoredValue::Int64(i64::try_from(too_large_width).unwrap()),
                StoredValue::Text(" ".into()),
            ],
            PadSide::Left,
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        let too_large = "a".repeat(MAX_STRING_OUTPUT_BYTES + 1);
        let err = eval_replace_function(
            "replace",
            vec![
                StoredValue::Text(too_large),
                StoredValue::Text("z".into()),
                StoredValue::Text("zz".into()),
            ],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        let err = eval_concat_function(vec![
            StoredValue::Text("a".repeat(MAX_STRING_OUTPUT_BYTES)),
            StoredValue::Text("a".into()),
        ])
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        let err = eval_concat_ws_function(vec![
            StoredValue::Text(",".into()),
            StoredValue::Text("a".repeat(MAX_STRING_OUTPUT_BYTES)),
            StoredValue::Text("a".into()),
        ])
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        let four_byte_char = char::from_u32(0x10ffff).unwrap().to_string();
        let err = eval_translate_function(
            "translate",
            vec![
                StoredValue::Text("a".repeat(MAX_STRING_OUTPUT_BYTES / 4 + 1)),
                StoredValue::Text("a".into()),
                StoredValue::Text(four_byte_char),
            ],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        let expanding_lowercase = char::from_u32(0x0130).unwrap().to_string();
        let err = eval_initcap_function(
            "initcap",
            vec![StoredValue::Text(
                expanding_lowercase.repeat(MAX_STRING_OUTPUT_BYTES / 3 + 2),
            )],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        let err = eval_overlay_function(
            "overlay",
            vec![
                StoredValue::Bytes(vec![1]),
                StoredValue::Bytes(vec![2; MAX_STRING_OUTPUT_BYTES + 1]),
                StoredValue::Int32(1),
                StoredValue::Int32(0),
            ],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        assert_eq!(
            eval_quote_literal_function(
                "quote_literal",
                vec![StoredValue::Text("a\\b".to_owned())],
            )
            .unwrap(),
            StoredValue::Text(r"E'a\\b'".to_owned())
        );
        assert_eq!(
            eval_quote_nullable_function(
                "quote_nullable",
                vec![StoredValue::Text("a\\b".to_owned())],
            )
            .unwrap(),
            StoredValue::Text(r"E'a\\b'".to_owned())
        );
        assert_eq!(
            eval_format_function(vec![
                StoredValue::Text("%L".into()),
                StoredValue::Text("a\\b".into()),
            ])
            .unwrap(),
            StoredValue::Text(r"E'a\\b'".to_owned())
        );
        let too_many_identifier_quotes = "\"".repeat(MAX_STRING_OUTPUT_BYTES / 2);
        let err = eval_quote_ident_function(
            "quote_ident",
            vec![StoredValue::Text(too_many_identifier_quotes.clone())],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        let err = eval_format_function(vec![
            StoredValue::Text("%I".into()),
            StoredValue::Text(too_many_identifier_quotes),
        ])
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        let err = eval_quote_ident_function(
            "quote_ident",
            vec![StoredValue::Text("a".repeat(MAX_STRING_OUTPUT_BYTES + 1))],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));

        let too_many_literal_quotes = "'".repeat(MAX_STRING_OUTPUT_BYTES / 2);
        let err = eval_quote_literal_function(
            "quote_literal",
            vec![StoredValue::Text(too_many_literal_quotes.clone())],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        let err = eval_quote_nullable_function(
            "quote_nullable",
            vec![StoredValue::Text(too_many_literal_quotes.clone())],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        let err = eval_format_function(vec![
            StoredValue::Text("%L".into()),
            StoredValue::Text(too_many_literal_quotes),
        ])
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
        assert_eq!(
            eval_substring_function(
                "substring",
                vec![
                    StoredValue::Bytes(vec![1, 2, 3]),
                    StoredValue::Int32(2),
                    StoredValue::Int32(1),
                ],
            )
            .unwrap(),
            StoredValue::Bytes(vec![2])
        );
        assert_eq!(
            eval_substring_function(
                "substring",
                vec![
                    StoredValue::Bytes(vec![1, 2, 3]),
                    StoredValue::Int32(0),
                    StoredValue::Int32(3),
                ],
            )
            .unwrap(),
            StoredValue::Bytes(vec![1, 2])
        );
        assert_eq!(
            eval_substring_function(
                "substring",
                vec![
                    StoredValue::Bytes(vec![1, 2, 3]),
                    StoredValue::Int32(-1),
                    StoredValue::Int32(4),
                ],
            )
            .unwrap(),
            StoredValue::Bytes(vec![1, 2])
        );
        assert_eq!(
            eval_overlay_function(
                "overlay",
                vec![
                    StoredValue::Bytes(vec![1, 2, 3, 4]),
                    StoredValue::Bytes(vec![0xaa, 0xbb]),
                    StoredValue::Int32(2),
                    StoredValue::Int32(2),
                ],
            )
            .unwrap(),
            StoredValue::Bytes(vec![1, 0xaa, 0xbb, 4])
        );
        let negative_count_err = eval_overlay_function(
            "overlay",
            vec![
                StoredValue::Bytes(vec![1, 2, 3]),
                StoredValue::Bytes(vec![0xff]),
                StoredValue::Int32(2),
                StoredValue::Int32(-1),
            ],
        )
        .unwrap_err();
        assert_eq!(
            negative_count_err.to_string(),
            "negative substring length not allowed"
        );
        let overlay_err = eval_overlay_function(
            "overlay",
            vec![
                StoredValue::Bytes(vec![1, 2, 3]),
                StoredValue::Bytes(vec![0xff]),
                StoredValue::Int32(0),
            ],
        )
        .unwrap_err();
        assert_eq!(
            overlay_err.to_string(),
            "negative substring length not allowed"
        );
        let overlay_overflow = eval_overlay_function(
            "overlay",
            vec![
                StoredValue::Bytes(vec![1, 2, 3]),
                StoredValue::Bytes(vec![0xff]),
                StoredValue::Int32(i32::MAX),
                StoredValue::Int32(1),
            ],
        )
        .unwrap_err();
        assert_eq!(overlay_overflow.to_string(), "integer out of range");
        assert!(matches!(overlay_overflow, Error::Other(ref msg) if msg == "integer out of range"));
        assert_eq!(
            eval_initcap_function("initcap", vec![StoredValue::Text("ßa".into())]).unwrap(),
            StoredValue::Text("SSa".into())
        );
        assert_eq!(split_part_impl("a,b,c", ",", -1).unwrap(), "c");
        assert_eq!(split_part_impl("a,b,c", ",", 2).unwrap(), "b");
    }

    #[test]
    fn test_pg18_string_null_propagation() {
        assert_eq!(
            eval_pad_function(
                "lpad",
                vec![
                    StoredValue::Text("db9".into()),
                    StoredValue::Int32(5),
                    StoredValue::Null,
                ],
                PadSide::Left,
            )
            .unwrap(),
            StoredValue::Null
        );
        assert_eq!(
            eval_pad_function(
                "rpad",
                vec![
                    StoredValue::Text("db9".into()),
                    StoredValue::Int32(5),
                    StoredValue::Null,
                ],
                PadSide::Right,
            )
            .unwrap(),
            StoredValue::Null
        );
        assert_eq!(
            eval_replace_function(
                "replace",
                vec![
                    StoredValue::Text("banana".into()),
                    StoredValue::Null,
                    StoredValue::Text("X".into()),
                ],
            )
            .unwrap(),
            StoredValue::Null
        );
        assert_eq!(
            eval_replace_function(
                "replace",
                vec![
                    StoredValue::Text("banana".into()),
                    StoredValue::Text("na".into()),
                    StoredValue::Null,
                ],
            )
            .unwrap(),
            StoredValue::Null
        );
        assert_eq!(
            eval_translate_function(
                "translate",
                vec![
                    StoredValue::Text("12345".into()),
                    StoredValue::Null,
                    StoredValue::Text("ax".into()),
                ],
            )
            .unwrap(),
            StoredValue::Null
        );
        assert_eq!(
            eval_translate_function(
                "translate",
                vec![
                    StoredValue::Text("12345".into()),
                    StoredValue::Text("143".into()),
                    StoredValue::Null,
                ],
            )
            .unwrap(),
            StoredValue::Null
        );
    }

    #[test]
    fn test_pg18_string_error_surfaces() {
        let substring_err = eval_substring_function(
            "substring",
            vec![
                StoredValue::Text("abc".into()),
                StoredValue::Int32(2),
                StoredValue::Int32(-1),
            ],
        )
        .unwrap_err();
        assert_eq!(
            substring_err.to_string(),
            "negative substring length not allowed"
        );
        let substring_type_err = eval_substring_function(
            "substring",
            vec![StoredValue::Text("abc".into()), StoredValue::Boolean(true)],
        )
        .unwrap_err();
        assert!(
            substring_type_err
                .to_string()
                .contains("substring position must be integer")
        );

        let overlay_err = eval_overlay_function(
            "overlay",
            vec![
                StoredValue::Text("abcdef".into()),
                StoredValue::Text("Z".into()),
                StoredValue::Int32(0),
            ],
        )
        .unwrap_err();
        assert_eq!(
            overlay_err.to_string(),
            "negative substring length not allowed"
        );
        let overlay_type_err = eval_overlay_function(
            "overlay",
            vec![
                StoredValue::Text("abcdef".into()),
                StoredValue::Text("Z".into()),
                StoredValue::Boolean(true),
            ],
        )
        .unwrap_err();
        assert!(
            overlay_type_err
                .to_string()
                .contains("requires integer start argument")
        );
        let overlay_negative_count_err = eval_overlay_function(
            "overlay",
            vec![
                StoredValue::Text("abcdef".into()),
                StoredValue::Text("Z".into()),
                StoredValue::Int32(2),
                StoredValue::Int32(-1),
            ],
        )
        .unwrap_err();
        assert_eq!(
            overlay_negative_count_err.to_string(),
            "negative substring length not allowed"
        );

        let overlay_overflow = eval_overlay_function(
            "overlay",
            vec![
                StoredValue::Text("abcdef".into()),
                StoredValue::Text("Z".into()),
                StoredValue::Int32(i32::MAX),
                StoredValue::Int32(1),
            ],
        )
        .unwrap_err();
        assert_eq!(overlay_overflow.to_string(), "integer out of range");
        assert!(matches!(overlay_overflow, Error::Other(ref msg) if msg == "integer out of range"));

        let like_tail_escape = eval_like_function(
            "__db9_like",
            vec![
                StoredValue::Text("a".into()),
                StoredValue::Text("a\\".into()),
                StoredValue::Text("\\".into()),
            ],
            false,
            false,
        )
        .unwrap();
        assert_eq!(like_tail_escape, StoredValue::Boolean(false));

        let like_err = eval_like_function(
            "__db9_like",
            vec![
                StoredValue::Text("a\\".into()),
                StoredValue::Text("a\\".into()),
                StoredValue::Text("\\".into()),
            ],
            false,
            false,
        )
        .unwrap_err();
        assert_eq!(
            like_err.to_string(),
            "LIKE pattern must not end with escape character"
        );

        let like_empty_source = eval_like_function(
            "__db9_like",
            vec![
                StoredValue::Text(String::new()),
                StoredValue::Text("\\".into()),
                StoredValue::Text("\\".into()),
            ],
            false,
            false,
        )
        .unwrap();
        assert_eq!(like_empty_source, StoredValue::Boolean(false));
    }

    #[test]
    fn test_pg18_like_escape_validation_order_and_surface() {
        assert_eq!(
            eval_like_function(
                "__db9_ilike",
                vec![
                    StoredValue::Text("A_b".into()),
                    StoredValue::Text("a!_b".into()),
                    StoredValue::Text("!".into()),
                ],
                true,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(true)
        );
        assert_eq!(
            eval_like_function(
                "__db9_like",
                vec![
                    StoredValue::Text("A_b".into()),
                    StoredValue::Text("A_b".into()),
                    StoredValue::Text(String::new()),
                ],
                false,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(true)
        );

        let source_null_invalid_escape_err = eval_like_function(
            "__db9_like",
            vec![
                StoredValue::Null,
                StoredValue::Text("a".into()),
                StoredValue::Text("xx".into()),
            ],
            false,
            false,
        )
        .unwrap_err();
        assert_eq!(
            source_null_invalid_escape_err.to_string(),
            "invalid escape string"
        );

        assert_eq!(
            eval_like_function(
                "__db9_like",
                vec![
                    StoredValue::Text("a".into()),
                    StoredValue::Null,
                    StoredValue::Text("xx".into()),
                ],
                false,
                false,
            )
            .unwrap(),
            StoredValue::Null
        );
    }

    #[test]
    fn test_pg18_ilike_does_not_expand_unicode_characters() {
        assert_eq!(
            eval_like_function(
                "__db9_ilike",
                vec![
                    StoredValue::Text("\u{0130}".into()),
                    StoredValue::Text("_".into()),
                    StoredValue::Text("\\".into()),
                ],
                true,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(true)
        );
        assert_eq!(
            eval_like_function(
                "__db9_ilike",
                vec![
                    StoredValue::Text("\u{0130}".into()),
                    StoredValue::Text("i_".into()),
                    StoredValue::Text("\\".into()),
                ],
                true,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(false)
        );
        assert_eq!(
            eval_like_function(
                "__db9_ilike",
                vec![
                    StoredValue::Text("\u{00DF}".into()),
                    StoredValue::Text("ss".into()),
                    StoredValue::Text("\\".into()),
                ],
                true,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(false)
        );
        assert_eq!(
            eval_like_function(
                "__db9_ilike",
                vec![
                    StoredValue::Text("\u{03A3}".into()),
                    StoredValue::Text("\u{03C3}".into()),
                    StoredValue::Text("\\".into()),
                ],
                true,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(true)
        );
    }

    #[test]
    fn test_pg18_ilike_escape_character_is_case_sensitive() {
        assert_eq!(
            eval_like_function(
                "__db9_ilike",
                vec![
                    StoredValue::Text("xyz".into()),
                    StoredValue::Text("x%".into()),
                    StoredValue::Text("X".into()),
                ],
                true,
                false,
            )
            .unwrap(),
            StoredValue::Boolean(true)
        );
    }

    #[test]
    fn test_split_part_matches_pg_negative_index_semantics() {
        assert_eq!(
            eval_split_part_function(
                "split_part",
                vec![
                    StoredValue::Text("a,b,c".into()),
                    StoredValue::Text(",".into()),
                    StoredValue::Int32(-1),
                ],
            )
            .unwrap(),
            StoredValue::Text("c".into())
        );
        assert_eq!(
            eval_split_part_function(
                "split_part",
                vec![
                    StoredValue::Text("a,b,c".into()),
                    StoredValue::Text(",".into()),
                    StoredValue::Int32(-2),
                ],
            )
            .unwrap(),
            StoredValue::Text("b".into())
        );
        assert_eq!(
            eval_split_part_function(
                "split_part",
                vec![
                    StoredValue::Text("a,b,c".into()),
                    StoredValue::Text(",".into()),
                    StoredValue::Int32(-4),
                ],
            )
            .unwrap(),
            StoredValue::Text(String::new())
        );
    }

    #[test]
    fn test_split_part_zero_rejects_with_pg_error() {
        let err = eval_split_part_function(
            "split_part",
            vec![
                StoredValue::Text("a,b,c".into()),
                StoredValue::Text(",".into()),
                StoredValue::Int32(0),
            ],
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "field position must not be zero");
    }

    #[test]
    fn test_split_part_empty_delimiter_matches_pg() {
        assert_eq!(
            eval_split_part_function(
                "split_part",
                vec![
                    StoredValue::Text("abc".into()),
                    StoredValue::Text(String::new()),
                    StoredValue::Int32(1),
                ],
            )
            .unwrap(),
            StoredValue::Text("abc".into())
        );
        assert_eq!(
            eval_split_part_function(
                "split_part",
                vec![
                    StoredValue::Text("abc".into()),
                    StoredValue::Text(String::new()),
                    StoredValue::Int32(2),
                ],
            )
            .unwrap(),
            StoredValue::Text(String::new())
        );
        assert_eq!(
            eval_split_part_function(
                "split_part",
                vec![
                    StoredValue::Text("abc".into()),
                    StoredValue::Text(String::new()),
                    StoredValue::Int32(-1),
                ],
            )
            .unwrap(),
            StoredValue::Text("abc".into())
        );
    }

    #[test]
    fn chr_matches_pg_error_surface() {
        assert_eq!(
            eval_chr_function("chr", vec![StoredValue::Int32(65)]).unwrap(),
            StoredValue::Text("A".to_owned())
        );
        assert_eq!(
            eval_chr_function("chr", vec![StoredValue::Int32(0)])
                .unwrap_err()
                .to_string(),
            "null character not permitted"
        );
        assert_eq!(
            eval_chr_function("chr", vec![StoredValue::Int32(-1)])
                .unwrap_err()
                .to_string(),
            "character number must be positive"
        );
        assert_eq!(
            eval_chr_function("chr", vec![StoredValue::Int32(55_296)])
                .unwrap_err()
                .to_string(),
            "requested character not valid for encoding: 55296"
        );
        assert_eq!(
            eval_chr_function("chr", vec![StoredValue::Int64(1_114_112)])
                .unwrap_err()
                .to_string(),
            "requested character too large for encoding: 1114112"
        );
    }
}

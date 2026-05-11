use std::{collections::BTreeMap, str::FromStr};

use bigdecimal::BigDecimal;
use serde_json::value::RawValue;

use super::super::*;

const MAX_JSON_PATH_RECURSION_DEPTH: usize = 64;
const MAX_JSON_RECURSION_DEPTH: usize = 64;

fn json_recursion_depth_error() -> Error {
    Error::Other("json value is too deep".to_owned())
}

pub(in super::super) fn stored_value_to_json(value: &StoredValue) -> Result<serde_json::Value> {
    stored_value_to_json_inner(value, 0)
}

fn stored_value_to_json_inner(value: &StoredValue, depth: usize) -> Result<serde_json::Value> {
    Ok(match value {
        StoredValue::Null => serde_json::Value::Null,
        StoredValue::Boolean(value) => serde_json::Value::Bool(*value),
        StoredValue::Int32(value) => serde_json::Value::Number(serde_json::Number::from(*value)),
        StoredValue::Int64(value) => serde_json::Value::Number(serde_json::Number::from(*value)),
        StoredValue::Float64(value) => json_float64_value(*value),
        StoredValue::Text(value) => serde_json::Value::String(value.clone()),
        StoredValue::Json(value) | StoredValue::Jsonb(value) => {
            serde_json::from_str(value).unwrap_or_else(|_| serde_json::Value::String(value.clone()))
        }
        StoredValue::Array(values) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            serde_json::Value::Array(
                values
                    .iter()
                    .map(|value| stored_value_to_json_inner(value, depth + 1))
                    .collect::<Result<Vec<_>>>()?,
            )
        }
        StoredValue::Timestamp(_) => serde_json::Value::String(
            stored_value_to_string(value).unwrap_or_else(|_| value.kind_name().to_owned()),
        ),
        StoredValue::Uuid(bytes) => {
            serde_json::Value::String(uuid::Uuid::from_bytes(*bytes).to_string())
        }
        StoredValue::Bytes(value) => {
            serde_json::Value::String(format!("\\x{}", hex::encode(value)))
        }
        StoredValue::Interval(value) => serde_json::Value::String(stored_interval_to_string(value)),
        StoredValue::Vector(values) => serde_json::Value::Array(
            values
                .iter()
                .filter_map(|value| serde_json::Number::from_f64(*value))
                .map(serde_json::Value::Number)
                .collect(),
        ),
        StoredValue::Time(_) => serde_json::Value::String(
            stored_value_to_string(value).unwrap_or_else(|_| value.kind_name().to_owned()),
        ),
        StoredValue::Date(value) => serde_json::Value::String(stored_date_to_string(*value)),
        StoredValue::Numeric(value) => json_numeric_value(value),
        StoredValue::Tsvector(value) | StoredValue::Tsquery(value) => {
            serde_json::Value::String(value.clone())
        }
    })
}

fn json_float64_value(value: f64) -> serde_json::Value {
    if let Some(number) = serde_json::Number::from_f64(value) {
        return serde_json::Value::Number(number);
    }
    let rendered = if value.is_nan() {
        "NaN"
    } else if value.is_sign_positive() {
        "Infinity"
    } else {
        "-Infinity"
    };
    serde_json::Value::String(rendered.to_owned())
}

fn json_numeric_value(value: &StoredDecimal) -> serde_json::Value {
    let rendered = stored_decimal_to_string(value);
    if stored_decimal_special_value(value).is_some() {
        return serde_json::Value::String(rendered);
    }
    serde_json::Value::Number(serde_json::Number::from_string_unchecked(rendered))
}

fn render_json_numeric_text_pg(value: &StoredDecimal) -> String {
    match json_numeric_value(value) {
        serde_json::Value::Number(number) => number.to_string(),
        serde_json::Value::String(value) => serde_json::Value::String(value).to_string(),
        _ => unreachable!("numeric JSON helper only returns number or string"),
    }
}

pub(in super::super) fn render_json_text_pg_from_stored_value(
    value: &StoredValue,
) -> Result<String> {
    render_json_text_pg_from_stored_value_inner(value, 0)
}

fn render_json_text_pg_from_stored_value_inner(
    value: &StoredValue,
    depth: usize,
) -> Result<String> {
    match value {
        StoredValue::Json(value) => Ok(value.clone()),
        StoredValue::Jsonb(value) => Ok(format_jsonb_pg_str(value)),
        StoredValue::Array(values) => render_json_text_pg_array_inner(values, depth),
        StoredValue::Numeric(value) => Ok(render_json_numeric_text_pg(value)),
        other => Ok(stored_value_to_json(other)?.to_string()),
    }
}

pub(in super::super) fn render_json_text_pg_array(values: &[StoredValue]) -> Result<String> {
    render_json_text_pg_array_inner(values, 0)
}

fn render_json_text_pg_array_inner(values: &[StoredValue], depth: usize) -> Result<String> {
    if depth >= MAX_JSON_RECURSION_DEPTH {
        return Err(json_recursion_depth_error());
    }

    let mut out = String::new();
    push_char_checked(&mut out, '[')?;
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            push_str_checked(&mut out, ", ")?;
        }
        let rendered = render_json_text_pg_from_stored_value_inner(value, depth + 1)?;
        push_str_checked(&mut out, &rendered)?;
    }
    push_char_checked(&mut out, ']')?;
    Ok(out)
}

fn render_jsonb_text_pg_from_stored_value(value: &StoredValue) -> Result<String> {
    render_jsonb_text_pg_from_stored_value_inner(value, 0)
}

fn render_jsonb_text_pg_from_stored_value_inner(
    value: &StoredValue,
    depth: usize,
) -> Result<String> {
    match value {
        StoredValue::Json(value) | StoredValue::Jsonb(value) => Ok(format_jsonb_pg_str(value)),
        StoredValue::Array(values) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            let rendered: Vec<String> = values
                .iter()
                .map(|value| render_jsonb_text_pg_from_stored_value_inner(value, depth + 1))
                .collect::<Result<Vec<_>>>()?;
            Ok(format!("[{}]", rendered.join(",")))
        }
        StoredValue::Numeric(value) => Ok(render_json_numeric_text_pg(value)),
        other => Ok(stored_value_to_json(other)?.to_string()),
    }
}

fn stored_interval_to_string(interval: &StoredIntervalValue) -> String {
    let mut parts = Vec::new();
    if interval.months != 0 {
        let years = interval.months / 12;
        let months = interval.months % 12;
        if years != 0 {
            parts.push(format!(
                "{} year{}",
                years,
                if years.abs() != 1 { "s" } else { "" }
            ));
        }
        if months != 0 {
            parts.push(format!(
                "{} mon{}",
                months,
                if months.abs() != 1 { "s" } else { "" }
            ));
        }
    }

    let days = interval.millis / (1000 * 60 * 60 * 24);
    let remaining = interval.millis % (1000 * 60 * 60 * 24);
    if days != 0 {
        parts.push(format!(
            "{} day{}",
            days,
            if days.abs() != 1 { "s" } else { "" }
        ));
    }
    if remaining != 0 || parts.is_empty() {
        let negative = remaining < 0;
        let abs_remaining = remaining.unsigned_abs();
        let hours = abs_remaining / (1000_u64 * 60 * 60);
        let mins = (abs_remaining % (1000_u64 * 60 * 60)) / (1000_u64 * 60);
        let secs = (abs_remaining % (1000_u64 * 60)) / 1000_u64;
        let millis = abs_remaining % 1000_u64;
        let sign = if negative { "-" } else { "" };
        if millis == 0 {
            parts.push(format!("{sign}{hours:02}:{mins:02}:{secs:02}"));
        } else {
            let mut fraction = format!("{millis:03}");
            while fraction.ends_with('0') {
                fraction.pop();
            }
            parts.push(format!("{sign}{hours:02}:{mins:02}:{secs:02}.{fraction}"));
        }
    }

    parts.join(" ")
}

fn stored_date_to_string(days: i32) -> String {
    let epoch =
        chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("unix epoch date should always exist");
    epoch
        .checked_add_signed(chrono::Duration::days(i64::from(days)))
        .map(|date| date.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| days.to_string())
}

pub(in super::super) fn format_jsonb_pg(value: &serde_json::Value) -> Result<String> {
    let mut out = String::new();
    write_jsonb_pg(&mut out, value, 0)?;
    Ok(out)
}

pub(in super::super) fn format_jsonb_pg_str(raw: &str) -> String {
    try_format_jsonb_pg_raw_str(raw).unwrap_or_else(|_| raw.to_owned())
}

fn try_format_jsonb_pg_raw_str(raw: &str) -> std::result::Result<String, ()> {
    let value = serde_json::from_str::<serde_json::Value>(raw.trim()).map_err(|_| ())?;
    format_jsonb_pg(&value).map_err(|_| ())
}

pub(in super::super) fn sorted_jsonb_object_items(
    values: &serde_json::Map<String, serde_json::Value>,
) -> Vec<(&String, &serde_json::Value)> {
    use std::cmp::Ordering;

    let mut items: Vec<(&String, &serde_json::Value)> = values.iter().collect();
    items.sort_by(
        |(left_key, _), (right_key, _)| match left_key.len().cmp(&right_key.len()) {
            Ordering::Equal => left_key.cmp(right_key),
            other => other,
        },
    );
    items
}

pub(in super::super) fn write_jsonb_pg(
    out: &mut String,
    value: &serde_json::Value,
    depth: usize,
) -> Result<()> {
    match value {
        serde_json::Value::Null => out.push_str("null"),
        serde_json::Value::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
        serde_json::Value::Number(value) => out.push_str(&value.to_string()),
        serde_json::Value::String(value) => {
            if let Ok(escaped) = serde_json::to_string(value) {
                out.push_str(&escaped);
            } else {
                out.push_str("\"\"");
            }
        }
        serde_json::Value::Array(values) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            out.push('[');
            for (index, item) in values.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                write_jsonb_pg(out, item, depth + 1)?;
            }
            out.push(']');
        }
        serde_json::Value::Object(values) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            use std::cmp::Ordering;

            let mut items: Vec<(&String, &serde_json::Value)> = values.iter().collect();
            items.sort_by(|(left_key, _), (right_key, _)| {
                match left_key.len().cmp(&right_key.len()) {
                    Ordering::Equal => left_key.cmp(right_key),
                    other => other,
                }
            });

            out.push('{');
            for (index, (key, value)) in items.into_iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                if let Ok(escaped_key) = serde_json::to_string(key) {
                    out.push_str(&escaped_key);
                } else {
                    out.push_str("\"\"");
                }
                out.push_str(": ");
                write_jsonb_pg(out, value, depth + 1)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

pub(in super::super) fn format_jsonb_pretty_pg(value: &serde_json::Value) -> Result<String> {
    let mut out = String::new();
    write_jsonb_pretty_pg(&mut out, value, 0)?;
    Ok(out)
}

pub(in super::super) fn write_jsonb_pretty_indent(out: &mut String, depth: usize) {
    for _ in 0..depth {
        out.push_str("    ");
    }
}

pub(in super::super) fn write_jsonb_pretty_pg(
    out: &mut String,
    value: &serde_json::Value,
    depth: usize,
) -> Result<()> {
    match value {
        serde_json::Value::Array(values) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            if values.is_empty() {
                out.push_str("[]");
                return Ok(());
            }

            out.push_str("[\n");
            for (index, item) in values.iter().enumerate() {
                write_jsonb_pretty_indent(out, depth + 1);
                write_jsonb_pretty_pg(out, item, depth + 1)?;
                if index + 1 < values.len() {
                    out.push(',');
                }
                out.push('\n');
            }
            write_jsonb_pretty_indent(out, depth);
            out.push(']');
        }
        serde_json::Value::Object(values) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            if values.is_empty() {
                out.push_str("{}");
                return Ok(());
            }

            out.push_str("{\n");
            let items = sorted_jsonb_object_items(values);
            for (index, (key, value)) in items.iter().enumerate() {
                write_jsonb_pretty_indent(out, depth + 1);
                if let Ok(escaped_key) = serde_json::to_string(key) {
                    out.push_str(&escaped_key);
                } else {
                    out.push_str("\"\"");
                }
                out.push_str(": ");
                write_jsonb_pretty_pg(out, value, depth + 1)?;
                if index + 1 < items.len() {
                    out.push(',');
                }
                out.push('\n');
            }
            write_jsonb_pretty_indent(out, depth);
            out.push('}');
        }
        _ => write_jsonb_pg(out, value, depth)?,
    }
    Ok(())
}

pub(in super::super) fn jsonb_exists(json: &serde_json::Value, key: &str) -> bool {
    match json {
        serde_json::Value::Object(values) => values.contains_key(key),
        serde_json::Value::Array(values) => values
            .iter()
            .any(|value| matches!(value, serde_json::Value::String(candidate) if candidate == key)),
        _ => false,
    }
}

pub(in super::super) fn jsonb_exists_any<'a, I>(json: &serde_json::Value, keys: I) -> bool
where
    I: IntoIterator<Item = &'a str>,
{
    match json {
        serde_json::Value::Object(values) => keys.into_iter().any(|key| values.contains_key(key)),
        serde_json::Value::Array(values) => keys.into_iter().any(|key| {
            values.iter().any(
                |value| matches!(value, serde_json::Value::String(candidate) if candidate == key),
            )
        }),
        _ => false,
    }
}

pub(in super::super) fn jsonb_exists_all<'a, I>(json: &serde_json::Value, keys: I) -> bool
where
    I: IntoIterator<Item = &'a str>,
{
    match json {
        serde_json::Value::Object(values) => keys.into_iter().all(|key| values.contains_key(key)),
        serde_json::Value::Array(values) => keys.into_iter().all(|key| {
            values.iter().any(
                |value| matches!(value, serde_json::Value::String(candidate) if candidate == key),
            )
        }),
        _ => false,
    }
}

pub(in super::super) fn jsonb_values_equal(left: &str, right: &str) -> Result<bool> {
    let left = parse_jsonb_comparable_value(left)?;
    let right = parse_jsonb_comparable_value(right)?;
    jsonb_comparable_eq(&left, &right, 0)
}

enum JsonbComparableValue {
    Null,
    Bool(bool),
    Number(BigDecimal),
    String(String),
    Array(Vec<JsonbComparableValue>),
    Object(BTreeMap<String, JsonbComparableValue>),
}

fn parse_jsonb_comparable_value(raw: &str) -> Result<JsonbComparableValue> {
    parse_jsonb_comparable_value_inner(raw, 0)
}

fn parse_jsonb_comparable_value_inner(raw: &str, depth: usize) -> Result<JsonbComparableValue> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Error::Other("Invalid JSONB value: empty input".to_owned()));
    }

    match trimmed.as_bytes()[0] {
        b'n' if trimmed == "null" => Ok(JsonbComparableValue::Null),
        b't' if trimmed == "true" => Ok(JsonbComparableValue::Bool(true)),
        b'f' if trimmed == "false" => Ok(JsonbComparableValue::Bool(false)),
        b'"' => {
            let value = serde_json::from_str(trimmed)
                .map_err(|err| Error::Other(format!("Invalid JSONB value: {err}")))?;
            Ok(JsonbComparableValue::String(value))
        }
        b'[' => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            let values = serde_json::from_str::<Vec<Box<RawValue>>>(trimmed)
                .map_err(|err| Error::Other(format!("Invalid JSONB value: {err}")))?;
            values
                .into_iter()
                .map(|value| parse_jsonb_comparable_value_inner(value.get(), depth + 1))
                .collect::<Result<Vec<_>>>()
                .map(JsonbComparableValue::Array)
        }
        b'{' => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            let values = serde_json::from_str::<BTreeMap<String, Box<RawValue>>>(trimmed)
                .map_err(|err| Error::Other(format!("Invalid JSONB value: {err}")))?;
            values
                .into_iter()
                .map(|(key, value)| {
                    Ok((
                        key,
                        parse_jsonb_comparable_value_inner(value.get(), depth + 1)?,
                    ))
                })
                .collect::<Result<BTreeMap<_, _>>>()
                .map(JsonbComparableValue::Object)
        }
        b'-' | b'0'..=b'9' => {
            let _: serde_json::Number = serde_json::from_str(trimmed)
                .map_err(|err| Error::Other(format!("Invalid JSONB value: {err}")))?;
            BigDecimal::from_str(trimmed)
                .map(JsonbComparableValue::Number)
                .map_err(|err| Error::Other(format!("Invalid JSONB value: {err}")))
        }
        _ => Err(Error::Other(format!("Invalid JSONB value: {trimmed}"))),
    }
}

fn jsonb_comparable_eq(
    left: &JsonbComparableValue,
    right: &JsonbComparableValue,
    depth: usize,
) -> Result<bool> {
    match (left, right) {
        (JsonbComparableValue::Null, JsonbComparableValue::Null) => Ok(true),
        (JsonbComparableValue::Bool(left), JsonbComparableValue::Bool(right)) => Ok(left == right),
        (JsonbComparableValue::Number(left), JsonbComparableValue::Number(right)) => {
            Ok(left == right)
        }
        (JsonbComparableValue::String(left), JsonbComparableValue::String(right)) => {
            Ok(left == right)
        }
        (JsonbComparableValue::Array(left), JsonbComparableValue::Array(right)) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            if left.len() != right.len() {
                return Ok(false);
            }
            for (left, right) in left.iter().zip(right.iter()) {
                if !jsonb_comparable_eq(left, right, depth + 1)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        (JsonbComparableValue::Object(left), JsonbComparableValue::Object(right)) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            if left.len() != right.len() {
                return Ok(false);
            }
            for (key, left) in left.iter() {
                let Some(right) = right.get(key) else {
                    return Ok(false);
                };
                if !jsonb_comparable_eq(left, right, depth + 1)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn jsonb_comparable_contains(
    container: &JsonbComparableValue,
    containee: &JsonbComparableValue,
) -> Result<bool> {
    jsonb_comparable_contains_inner(container, containee, 0)
}

fn jsonb_comparable_contains_inner(
    container: &JsonbComparableValue,
    containee: &JsonbComparableValue,
    depth: usize,
) -> Result<bool> {
    match (container, containee) {
        (JsonbComparableValue::Object(container), JsonbComparableValue::Object(containee)) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            for (key, containee_value) in containee {
                let Some(container_value) = container.get(key) else {
                    return Ok(false);
                };
                if !jsonb_comparable_contains_inner(container_value, containee_value, depth + 1)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        (JsonbComparableValue::Array(container), JsonbComparableValue::Array(containee)) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            for containee_elem in containee {
                if !jsonb_array_member_contains_inner(container, containee_elem, depth + 1)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        (JsonbComparableValue::Array(container), containee) => {
            jsonb_array_member_contains_inner(container, containee, depth + 1)
        }
        _ => jsonb_comparable_eq(container, containee, depth + 1),
    }
}

fn jsonb_array_member_contains_inner(
    container: &[JsonbComparableValue],
    containee: &JsonbComparableValue,
    depth: usize,
) -> Result<bool> {
    match containee {
        JsonbComparableValue::Array(_) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            for container_elem in container {
                if let JsonbComparableValue::Array(_) = container_elem {
                    if jsonb_comparable_contains_inner(container_elem, containee, depth + 1)? {
                        return Ok(true);
                    }
                }
            }
            Ok(false)
        }
        JsonbComparableValue::Object(_) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            for container_elem in container {
                if let JsonbComparableValue::Object(_) = container_elem {
                    if jsonb_comparable_contains_inner(container_elem, containee, depth + 1)? {
                        return Ok(true);
                    }
                }
            }
            Ok(false)
        }
        _ => {
            for container_elem in container {
                if jsonb_comparable_eq(container_elem, containee, depth + 1)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
    }
}

pub(in super::super) fn parse_pg_text_array_literal(value: &str) -> Result<Vec<Option<String>>> {
    let trimmed = value.trim();
    if trimmed.starts_with('{') && trimmed.ends_with('}') && trimmed.len() >= 2 {
        let inner = &trimmed[1..trimmed.len() - 1];
        if inner.is_empty() {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let mut current = String::new();
        let mut in_quotes = false;
        let mut escape_next = false;
        let mut quoted = false;
        let mut after_quoted = false;

        for ch in inner.chars() {
            if escape_next {
                current.push(ch);
                escape_next = false;
                continue;
            }

            if in_quotes {
                match ch {
                    '\\' => escape_next = true,
                    '"' => {
                        in_quotes = false;
                        after_quoted = true;
                    }
                    other => current.push(other),
                }
                continue;
            }

            if after_quoted {
                match ch {
                    ',' => {
                        out.push(parse_pg_text_array_element(&current, true)?);
                        current.clear();
                        quoted = false;
                        after_quoted = false;
                    }
                    whitespace if whitespace.is_whitespace() => {}
                    _ => return Err(Error::Other("invalid text[] path literal".to_owned())),
                }
                continue;
            }

            match ch {
                ',' => {
                    out.push(parse_pg_text_array_element(&current, quoted)?);
                    current.clear();
                    quoted = false;
                }
                '"' if current.trim().is_empty() && !quoted => {
                    current.clear();
                    in_quotes = true;
                    quoted = true;
                }
                '"' => return Err(Error::Other("invalid text[] path literal".to_owned())),
                '\\' => escape_next = true,
                whitespace if quoted && whitespace.is_whitespace() => {}
                other => {
                    current.push(other);
                }
            }
        }

        if escape_next || in_quotes {
            return Err(Error::Other("invalid text[] path literal".to_owned()));
        }

        out.push(parse_pg_text_array_element(&current, quoted)?);
        return Ok(out);
    }
    Ok(vec![Some(trimmed.to_owned())])
}

fn parse_pg_text_array_element(value: &str, quoted: bool) -> Result<Option<String>> {
    if quoted {
        Ok(Some(value.to_owned()))
    } else {
        let trimmed = value.trim();
        if trimmed.eq_ignore_ascii_case("NULL") {
            Ok(None)
        } else if trimmed.is_empty() {
            Err(Error::Other("invalid text[] path literal".to_owned()))
        } else {
            Ok(Some(trimmed.to_owned()))
        }
    }
}

pub(in super::super) fn json_path_from_stored_value(
    path: &StoredValue,
) -> Result<Option<Vec<String>>> {
    match path {
        StoredValue::Array(values) => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                match value {
                    StoredValue::Null => return Ok(None),
                    StoredValue::Text(value) => out.push(value.clone()),
                    other => out.push(stored_value_to_string(other)?),
                }
            }
            Ok(Some(out))
        }
        StoredValue::Text(value) => {
            parse_pg_text_array_literal(value).map(|parts| parts.into_iter().collect())
        }
        StoredValue::Null => Ok(None),
        other => Err(Error::Other(format!(
            "DB9 JSON path must be text[] or array literal, got {}",
            other.kind_name()
        ))),
    }
}

pub(in super::super) fn json_get_path<'a>(
    mut current: &'a serde_json::Value,
    path: &[String],
) -> Option<&'a serde_json::Value> {
    for key in path {
        match current {
            serde_json::Value::Object(values) => current = values.get(key)?,
            serde_json::Value::Array(values) => {
                let index: i64 = key.parse().ok()?;
                let index = if index < 0 {
                    (values.len() as i64 + index) as usize
                } else {
                    index as usize
                };
                current = values.get(index)?;
            }
            _ => return None,
        }
    }
    Some(current)
}

pub(in super::super) fn json_delete_path(
    current: &mut serde_json::Value,
    path: &[String],
    depth: usize,
) -> Result<bool> {
    if depth >= MAX_JSON_PATH_RECURSION_DEPTH {
        return Err(Error::Other("json path is too deep".to_owned()));
    }
    if path.is_empty() {
        return Ok(false);
    }
    let key = &path[0];
    if path.len() == 1 {
        return Ok(match current {
            serde_json::Value::Object(values) => values.remove(key).is_some(),
            serde_json::Value::Array(values) => {
                if let Ok(index) = key.parse::<i64>() {
                    let index = if index < 0 {
                        values.len() as i64 + index
                    } else {
                        index
                    };
                    if index >= 0 && (index as usize) < values.len() {
                        values.remove(index as usize);
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            }
            _ => false,
        });
    }

    match current {
        serde_json::Value::Object(values) => {
            let Some(child) = values.get_mut(key) else {
                return Ok(false);
            };
            json_delete_path(child, &path[1..], depth + 1)
        }
        serde_json::Value::Array(values) => {
            let Ok(index) = key.parse::<i64>() else {
                return Ok(false);
            };
            let index = if index < 0 {
                values.len() as i64 + index
            } else {
                index
            };
            if index >= 0 && (index as usize) < values.len() {
                json_delete_path(&mut values[index as usize], &path[1..], depth + 1)
            } else {
                Ok(false)
            }
        }
        _ => Ok(false),
    }
}

pub(in super::super) fn json_text_output(
    value: &serde_json::Value,
    jsonb_text: bool,
) -> Result<StoredValue> {
    match value {
        serde_json::Value::Null => Ok(StoredValue::Null),
        serde_json::Value::String(value) => Ok(StoredValue::Text(value.clone())),
        other => Ok(StoredValue::Text(if jsonb_text {
            format_jsonb_pg(other)?
        } else {
            other.to_string()
        })),
    }
}

fn json_access_value_output(value: &serde_json::Value, jsonb_input: bool) -> Result<StoredValue> {
    if jsonb_input {
        Ok(StoredValue::Jsonb(format_jsonb_pg(value)?))
    } else {
        Ok(StoredValue::Json(value.to_string()))
    }
}

fn eval_jsonb_access_raw_function(
    function_name: &str,
    json_str: &str,
    right: StoredValue,
    operator: InternalJsonAccessOp,
) -> Result<StoredValue> {
    let mut json_value: serde_json::Value = serde_json::from_str(json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    match operator {
        InternalJsonAccessOp::HashArrow
        | InternalJsonAccessOp::HashLongArrow
        | InternalJsonAccessOp::HashMinus => {
            let Some(path) = json_path_from_stored_value(&right)? else {
                return Ok(StoredValue::Null);
            };
            match operator {
                InternalJsonAccessOp::HashArrow => match json_get_path(&json_value, &path) {
                    Some(value) => json_access_value_output(value, true),
                    None => Ok(StoredValue::Null),
                },
                InternalJsonAccessOp::HashLongArrow => match json_get_path(&json_value, &path) {
                    Some(value) => json_text_output(value, true),
                    None => Ok(StoredValue::Null),
                },
                InternalJsonAccessOp::HashMinus => {
                    json_delete_path(&mut json_value, &path, 0)?;
                    Ok(StoredValue::Jsonb(format_jsonb_pg(&json_value)?))
                }
                _ => unreachable!(),
            }
        }
        InternalJsonAccessOp::Arrow | InternalJsonAccessOp::LongArrow => {
            if right.is_null() {
                return Ok(StoredValue::Null);
            }
            let accessed = match right {
                StoredValue::Text(key) => json_value.get(&key),
                StoredValue::Int32(index) => {
                    if let Some(values) = json_value.as_array() {
                        let index = if index < 0 {
                            (values.len() as i32 + index) as usize
                        } else {
                            index as usize
                        };
                        values.get(index)
                    } else {
                        None
                    }
                }
                StoredValue::Int64(index) => {
                    if let Some(values) = json_value.as_array() {
                        let index = if index < 0 {
                            (values.len() as i64 + index) as usize
                        } else {
                            index as usize
                        };
                        values.get(index)
                    } else {
                        None
                    }
                }
                other => {
                    return Err(Error::Other(format!(
                        "DB9 function '{}' JSON key must be text or integer, got {}",
                        function_name,
                        other.kind_name()
                    )));
                }
            };

            match accessed {
                None => Ok(StoredValue::Null),
                Some(raw) => match operator {
                    InternalJsonAccessOp::Arrow => json_access_value_output(raw, true),
                    InternalJsonAccessOp::LongArrow => json_text_output(raw, true),
                    _ => unreachable!(),
                },
            }
        }
    }
}

pub(in super::super) fn eval_json_access_function(
    function_name: &str,
    args: Vec<StoredValue>,
    operator: InternalJsonAccessOp,
) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let left = iter.next().unwrap();
    let right = iter.next().unwrap();

    let (json_str, jsonb_input) = match left {
        StoredValue::Text(value) | StoredValue::Json(value) => (value, false),
        StoredValue::Jsonb(value) => (value, true),
        StoredValue::Null => return Ok(StoredValue::Null),
        other => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb input, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };
    if !jsonb_input && matches!(operator, InternalJsonAccessOp::HashMinus) {
        return Err(Error::Other(format!(
            "DB9 function '{}' requires jsonb input for #-",
            function_name
        )));
    }

    if jsonb_input {
        return eval_jsonb_access_raw_function(function_name, &json_str, right, operator);
    }

    let json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    match operator {
        InternalJsonAccessOp::HashArrow
        | InternalJsonAccessOp::HashLongArrow
        | InternalJsonAccessOp::HashMinus => {
            let Some(path) = json_path_from_stored_value(&right)? else {
                return Ok(StoredValue::Null);
            };
            match operator {
                InternalJsonAccessOp::HashArrow => match json_get_path(&json_value, &path) {
                    Some(value) => json_access_value_output(value, jsonb_input),
                    None => Ok(StoredValue::Null),
                },
                InternalJsonAccessOp::HashLongArrow => match json_get_path(&json_value, &path) {
                    Some(value) => json_text_output(value, jsonb_input),
                    None => Ok(StoredValue::Null),
                },
                InternalJsonAccessOp::HashMinus => unreachable!("json #- is rejected above"),
                _ => unreachable!(),
            }
        }
        InternalJsonAccessOp::Arrow | InternalJsonAccessOp::LongArrow => {
            if right.is_null() {
                return Ok(StoredValue::Null);
            }

            let accessed = match right {
                StoredValue::Text(key) => json_value.get(&key),
                StoredValue::Int32(index) => {
                    if let Some(values) = json_value.as_array() {
                        let index = if index < 0 {
                            (values.len() as i32 + index) as usize
                        } else {
                            index as usize
                        };
                        values.get(index)
                    } else {
                        None
                    }
                }
                StoredValue::Int64(index) => {
                    if let Some(values) = json_value.as_array() {
                        let index = if index < 0 {
                            (values.len() as i64 + index) as usize
                        } else {
                            index as usize
                        };
                        values.get(index)
                    } else {
                        None
                    }
                }
                other => {
                    return Err(Error::Other(format!(
                        "DB9 function '{}' JSON key must be text or integer, got {}",
                        function_name,
                        other.kind_name()
                    )));
                }
            };

            match accessed {
                None => Ok(StoredValue::Null),
                Some(value) => match operator {
                    InternalJsonAccessOp::Arrow => json_access_value_output(value, jsonb_input),
                    InternalJsonAccessOp::LongArrow => json_text_output(value, jsonb_input),
                    _ => unreachable!(),
                },
            }
        }
    }
}

pub(in super::super) fn eval_json_contains_function(
    function_name: &str,
    args: Vec<StoredValue>,
    contained_by: bool,
) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let left = iter.next().unwrap();
    let right = iter.next().unwrap();

    if left.is_null() || right.is_null() {
        return Ok(StoredValue::Null);
    }

    if let (StoredValue::Array(left_values), StoredValue::Array(right_values)) = (&left, &right) {
        let result = if contained_by {
            array_contains_element_like_pg(right_values, &left)?
        } else {
            array_contains_element_like_pg(left_values, &right)?
        };
        return Ok(StoredValue::Boolean(result));
    }

    let parse_json = |value: StoredValue| -> Result<JsonbComparableValue> {
        match value {
            StoredValue::Text(value) | StoredValue::Json(value) | StoredValue::Jsonb(value) => {
                parse_jsonb_comparable_value(&value).map_err(|err| {
                    Error::Other(format!(
                        "DB9 function '{}' received invalid JSON input: {err}",
                        function_name
                    ))
                })
            }
            other => Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb input, got {}",
                function_name,
                other.kind_name()
            ))),
        }
    };

    let left_json = parse_json(left)?;
    let right_json = parse_json(right)?;
    let result = if contained_by {
        jsonb_comparable_contains(&right_json, &left_json)?
    } else {
        jsonb_comparable_contains(&left_json, &right_json)?
    };
    Ok(StoredValue::Boolean(result))
}

pub(in super::super) fn eval_json_array_length_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    let json_str = match args.into_iter().next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };

    let json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;
    match json_value {
        serde_json::Value::Array(values) => Ok(StoredValue::Int32(values.len() as i32)),
        _ => Err(Error::Other(format!(
            "DB9 function '{}' cannot get array length of a non-array",
            function_name
        ))),
    }
}

pub(in super::super) fn eval_json_typeof_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    let json_str = match args.into_iter().next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };

    let json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;
    let type_name = match json_value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    };
    Ok(StoredValue::Text(type_name.to_owned()))
}

pub(in super::super) fn eval_json_build_object_function(
    function_name: &str,
    args: Vec<StoredValue>,
    jsonb_output: bool,
) -> Result<StoredValue> {
    if args.len() % 2 != 0 {
        return Err(Error::Other(format!(
            "DB9 function '{}' argument list must have even number of elements",
            function_name
        )));
    }

    if jsonb_output {
        let mut object = serde_json::Map::new();
        for (index, chunk) in args.chunks(2).enumerate() {
            if matches!(chunk[0], StoredValue::Null) {
                return Err(Error::Other(format!(
                    "DB9 function '{}' argument {}: key must not be null",
                    function_name,
                    index * 2 + 1
                )));
            }

            let key = match &chunk[0] {
                StoredValue::Text(value) => value.clone(),
                other => stored_value_to_string(other)?,
            };
            object.insert(key, stored_value_to_json(&chunk[1])?);
        }
        let formatted = format_jsonb_pg(&serde_json::Value::Object(object))?;
        check_output_byte_size(formatted.len())?;
        return Ok(StoredValue::Jsonb(formatted));
    }

    let mut raw = String::from("{");
    for (index, chunk) in args.chunks(2).enumerate() {
        if matches!(chunk[0], StoredValue::Null) {
            return Err(Error::Other(format!(
                "DB9 function '{}' argument {}: key must not be null",
                function_name,
                index * 2 + 1
            )));
        }

        let key = match &chunk[0] {
            StoredValue::Text(value) => value.clone(),
            other => stored_value_to_string(other)?,
        };
        let key_rendered = serde_json::Value::String(key).to_string();
        let value_rendered = render_json_text_pg_from_stored_value(&chunk[1])?;
        let separator_len = if index > 0 { 2 } else { 0 };
        check_output_byte_size(raw.len().saturating_add(separator_len))?;
        if index > 0 {
            raw.push_str(", ");
        }
        check_output_byte_size(
            raw.len()
                .saturating_add(key_rendered.len())
                .saturating_add(3)
                .saturating_add(value_rendered.len()),
        )?;
        raw.push_str(&key_rendered);
        raw.push_str(" : ");
        raw.push_str(&value_rendered);
    }

    check_output_byte_size(raw.len().saturating_add(1))?;
    raw.push('}');
    Ok(StoredValue::Json(raw))
}

pub(in super::super) fn eval_json_build_array_function(
    _function_name: &str,
    args: Vec<StoredValue>,
    jsonb_output: bool,
) -> Result<StoredValue> {
    Ok(if jsonb_output {
        let values: Vec<serde_json::Value> = args
            .iter()
            .map(stored_value_to_json)
            .collect::<Result<Vec<_>>>()?;
        let formatted = format_jsonb_pg(&serde_json::Value::Array(values))?;
        check_output_byte_size(formatted.len())?;
        StoredValue::Jsonb(formatted)
    } else {
        StoredValue::Json(render_json_text_pg_array(&args)?)
    })
}

fn json_object_value_text(value: &StoredValue) -> Result<Option<String>> {
    match value {
        StoredValue::Null => Ok(None),
        StoredValue::Text(value) => Ok(Some(value.clone())),
        other => Ok(Some(stored_value_to_string(other)?)),
    }
}

fn json_object_pairs_from_single_array(
    values: &[StoredValue],
) -> Result<Vec<(String, Option<String>)>> {
    if values
        .iter()
        .any(|value| matches!(value, StoredValue::Array(_)))
    {
        let mut pairs = Vec::with_capacity(values.len());
        for row in values {
            let StoredValue::Array(columns) = row else {
                return Err(Error::Other("array must have two columns".to_owned()));
            };
            if columns.len() != 2
                || columns
                    .iter()
                    .any(|value| matches!(value, StoredValue::Array(_)))
            {
                return Err(Error::Other("array must have two columns".to_owned()));
            }
            let key = match &columns[0] {
                StoredValue::Null => {
                    return Err(Error::Other(
                        "null value not allowed for object key".to_owned(),
                    ));
                }
                StoredValue::Text(value) => value.clone(),
                other => stored_value_to_string(other)?,
            };
            pairs.push((key, json_object_value_text(&columns[1])?));
        }
        return Ok(pairs);
    }

    if values.len() % 2 != 0 {
        return Err(Error::Other(
            "array must have even number of elements".to_owned(),
        ));
    }

    let mut pairs = Vec::with_capacity(values.len() / 2);
    for chunk in values.chunks(2) {
        let key = match &chunk[0] {
            StoredValue::Null => {
                return Err(Error::Other(
                    "null value not allowed for object key".to_owned(),
                ));
            }
            StoredValue::Text(value) => value.clone(),
            other => stored_value_to_string(other)?,
        };
        pairs.push((key, json_object_value_text(&chunk[1])?));
    }
    Ok(pairs)
}

fn json_object_pairs_from_two_arrays(
    keys: &[StoredValue],
    values: &[StoredValue],
) -> Result<Vec<(String, Option<String>)>> {
    if keys.len() != values.len() {
        return Err(Error::Other("mismatched array dimensions".to_owned()));
    }
    if keys
        .iter()
        .any(|value| matches!(value, StoredValue::Array(_)))
        || values
            .iter()
            .any(|value| matches!(value, StoredValue::Array(_)))
    {
        return Err(Error::Other("wrong number of array subscripts".to_owned()));
    }

    let mut pairs = Vec::with_capacity(keys.len());
    for (key, value) in keys.iter().zip(values.iter()) {
        let key = match key {
            StoredValue::Null => {
                return Err(Error::Other(
                    "null value not allowed for object key".to_owned(),
                ));
            }
            StoredValue::Text(value) => value.clone(),
            other => stored_value_to_string(other)?,
        };
        pairs.push((key, json_object_value_text(value)?));
    }
    Ok(pairs)
}

fn build_json_object_value(
    pairs: &[(String, Option<String>)],
    jsonb_output: bool,
) -> Result<StoredValue> {
    if jsonb_output {
        let mut object = serde_json::Map::new();
        for (key, value) in pairs {
            object.insert(
                key.clone(),
                match value {
                    Some(value) => serde_json::Value::String(value.clone()),
                    None => serde_json::Value::Null,
                },
            );
        }
        Ok(StoredValue::Jsonb(format_jsonb_pg(
            &serde_json::Value::Object(object),
        )?))
    } else {
        let rendered: Vec<String> = pairs
            .iter()
            .map(|(key, value)| {
                let value = match value {
                    Some(value) => serde_json::Value::String(value.clone()).to_string(),
                    None => "null".to_owned(),
                };
                format!("{} : {}", serde_json::Value::String(key.clone()), value)
            })
            .collect();
        Ok(StoredValue::Json(format!("{{{}}}", rendered.join(", "))))
    }
}

pub(in super::super) fn eval_json_object_function(
    function_name: &str,
    args: Vec<StoredValue>,
    jsonb_output: bool,
) -> Result<StoredValue> {
    let pairs = match args.as_slice() {
        [StoredValue::Null] => return Ok(StoredValue::Null),
        [StoredValue::Array(values)] => json_object_pairs_from_single_array(values)?,
        [StoredValue::Array(keys), StoredValue::Array(values)] => {
            json_object_pairs_from_two_arrays(keys, values)?
        }
        [StoredValue::Null, _] | [_, StoredValue::Null] => return Ok(StoredValue::Null),
        _ => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires text[] arguments",
                function_name
            )));
        }
    };
    build_json_object_value(&pairs, jsonb_output)
}

pub(in super::super) fn eval_json_extract_path_function(
    function_name: &str,
    args: Vec<StoredValue>,
    jsonb_output: bool,
) -> Result<StoredValue> {
    let mut iter = args.into_iter();
    let json_str = match iter.next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };

    let mut json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    for path_part in iter {
        let key = match path_part {
            StoredValue::Text(value) => value,
            other => stored_value_to_string(&other)?,
        };
        json_value = match &json_value {
            serde_json::Value::Object(_) => match json_value.get(&key) {
                Some(value) => value.clone(),
                None => return Ok(StoredValue::Null),
            },
            serde_json::Value::Array(arr) => match parse_json_path_index(&key, arr.len()) {
                Some(index) => arr[index].clone(),
                None => return Ok(StoredValue::Null),
            },
            _ => return Ok(StoredValue::Null),
        };
    }

    Ok(if jsonb_output {
        StoredValue::Jsonb(format_jsonb_pg(&json_value)?)
    } else {
        StoredValue::Json(json_value.to_string())
    })
}

pub(in super::super) fn eval_json_extract_path_text_function(
    function_name: &str,
    args: Vec<StoredValue>,
    jsonb_text: bool,
) -> Result<StoredValue> {
    let mut iter = args.into_iter();
    let json_str = match iter.next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };

    let mut json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    for path_part in iter {
        let key = match path_part {
            StoredValue::Text(value) => value,
            other => stored_value_to_string(&other)?,
        };
        json_value = match &json_value {
            serde_json::Value::Object(_) => match json_value.get(&key) {
                Some(value) => value.clone(),
                None => return Ok(StoredValue::Null),
            },
            serde_json::Value::Array(arr) => match parse_json_path_index(&key, arr.len()) {
                Some(index) => arr[index].clone(),
                None => return Ok(StoredValue::Null),
            },
            _ => return Ok(StoredValue::Null),
        };
    }

    json_text_output(&json_value, jsonb_text)
}

fn parse_json_path_index(value: &str, len: usize) -> Option<usize> {
    let raw_index: i64 = value.parse().ok()?;
    let normalized = if raw_index < 0 {
        len as i64 + raw_index
    } else {
        raw_index
    };
    if normalized < 0 {
        return None;
    }
    let normalized = usize::try_from(normalized).ok()?;
    (normalized < len).then_some(normalized)
}

pub(in super::super) fn eval_json_pretty_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    let json_str = match args.into_iter().next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };
    let json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;
    Ok(StoredValue::Text(format_jsonb_pretty_pg(&json_value)?))
}

fn strip_json_nulls(
    json_value: &mut serde_json::Value,
    strip_in_arrays: bool,
    depth: usize,
) -> Result<()> {
    match json_value {
        serde_json::Value::Object(values) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            for value in values.values_mut() {
                strip_json_nulls(value, strip_in_arrays, depth + 1)?;
            }
            values.retain(|_, value| !value.is_null());
        }
        serde_json::Value::Array(values) => {
            if depth >= MAX_JSON_RECURSION_DEPTH {
                return Err(json_recursion_depth_error());
            }
            for value in values.iter_mut() {
                strip_json_nulls(value, strip_in_arrays, depth + 1)?;
            }
            if strip_in_arrays {
                values.retain(|value| !value.is_null());
            }
        }
        _ => {}
    }
    Ok(())
}

pub(in super::super) fn eval_jsonb_strip_nulls_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    let mut iter = args.into_iter();
    let json_str = match iter.next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };
    let strip_in_arrays = match iter.next() {
        Some(StoredValue::Boolean(value)) => value,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        None => false,
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires boolean second argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };
    let mut json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;
    strip_json_nulls(&mut json_value, strip_in_arrays, 0)?;
    Ok(StoredValue::Jsonb(format_jsonb_pg(&json_value)?))
}

pub(in super::super) fn eval_to_json_function(
    function_name: &str,
    args: Vec<StoredValue>,
    jsonb_output: bool,
) -> Result<StoredValue> {
    if args.len() != 1 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 1 arg, got {}",
            function_name,
            args.len()
        )));
    }

    let rendered = render_jsonb_text_pg_from_stored_value(&args[0])?;
    Ok(if jsonb_output {
        StoredValue::Jsonb(rendered)
    } else {
        StoredValue::Json(rendered)
    })
}

pub(in super::super) fn eval_row_to_json_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 1 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 1 arg, got {}",
            function_name,
            args.len()
        )));
    }

    match &args[0] {
        StoredValue::Null => Ok(StoredValue::Null),
        StoredValue::Array(values) => {
            let mut fields = Vec::with_capacity(values.len());
            for (index, value) in values.iter().enumerate() {
                fields.push(format!(
                    "{}:{}",
                    serde_json::Value::String(format!("f{}", index + 1)),
                    render_jsonb_text_pg_from_stored_value(value)?
                ));
            }
            Ok(StoredValue::Json(format!("{{{}}}", fields.join(","))))
        }
        other => Ok(StoredValue::Json(render_jsonb_text_pg_from_stored_value(
            other,
        )?)),
    }
}

pub(in super::super) fn parse_jsonb_set_text_path(path: &str) -> Result<Vec<StoredValue>> {
    let path = path.trim();
    if !path.starts_with('{') || !path.ends_with('}') {
        return Err(Error::Other("invalid text[] path literal".to_owned()));
    }

    parse_pg_text_array_literal(path).map(|parts| {
        parts
            .into_iter()
            .map(|part| part.map_or(StoredValue::Null, StoredValue::Text))
            .collect()
    })
}

fn jsonb_insert_existing_key_message() -> String {
    "cannot replace existing key\nHINT:  Try using the function jsonb_set to replace key value."
        .to_owned()
}

fn jsonb_path_not_integer_message(path_offset: usize, key: &str) -> String {
    format!(
        "path element at position {} is not an integer: \"{}\"",
        path_offset + 1,
        key
    )
}

pub(in super::super) fn eval_jsonb_set_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    let mut iter = args.into_iter();
    let json_str = match iter.next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb as first argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };
    let path = match iter.next() {
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(StoredValue::Array(values)) => values,
        Some(StoredValue::Text(value)) => parse_jsonb_set_text_path(&value)?,
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires array path as second argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
        None => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires array path as second argument",
                function_name
            )));
        }
    };
    let new_value = match iter.next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => {
            serde_json::from_str(&value).unwrap_or(serde_json::Value::String(value))
        }
        Some(StoredValue::Int32(value)) => serde_json::Value::Number(value.into()),
        Some(StoredValue::Int64(value)) => serde_json::Value::Number(value.into()),
        Some(StoredValue::Boolean(value)) => serde_json::Value::Bool(value),
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(other) => serde_json::Value::String(stored_value_to_string(&other)?),
        None => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires new value as third argument",
                function_name
            )));
        }
    };
    let create_missing = match iter.next() {
        Some(StoredValue::Boolean(value)) => value,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(_) | None => true,
    };

    let mut json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    fn set_at_path(
        value: &mut serde_json::Value,
        path: &[StoredValue],
        new_value: serde_json::Value,
        create_missing: bool,
        path_offset: usize,
    ) -> Result<bool> {
        if path.is_empty() {
            return Ok(false);
        }
        if path_offset >= MAX_JSON_PATH_RECURSION_DEPTH {
            return Err(Error::Other("json path is too deep".to_owned()));
        }
        let key = match &path[0] {
            StoredValue::Text(value) => value.clone(),
            other => stored_value_to_string(other)?,
        };
        match value {
            serde_json::Value::Object(values) => {
                if path.len() == 1 {
                    if create_missing || values.contains_key(&key) {
                        values.insert(key, new_value);
                        return Ok(true);
                    }
                } else if let Some(child) = values.get_mut(&key) {
                    return set_at_path(
                        child,
                        &path[1..],
                        new_value,
                        create_missing,
                        path_offset + 1,
                    );
                }
            }
            serde_json::Value::Array(values) => {
                let raw_index = key
                    .parse::<isize>()
                    .map_err(|_| Error::Other(jsonb_path_not_integer_message(path_offset, &key)))?;
                let index = if raw_index >= 0 {
                    Some(raw_index as usize)
                } else {
                    let abs = raw_index.unsigned_abs();
                    if abs <= values.len() {
                        Some(values.len() - abs)
                    } else {
                        None
                    }
                };
                if path.len() == 1 {
                    if let Some(index) = index {
                        if index < values.len() {
                            values[index] = new_value;
                            return Ok(true);
                        }
                    }
                    if create_missing {
                        if raw_index < 0 && index.is_none() {
                            values.insert(0, new_value);
                        } else {
                            values.push(new_value);
                        }
                        return Ok(true);
                    }
                } else if let Some(index) = index {
                    if index < values.len() {
                        return set_at_path(
                            &mut values[index],
                            &path[1..],
                            new_value,
                            create_missing,
                            path_offset + 1,
                        );
                    }
                }
            }
            _ => {}
        }
        Ok(false)
    }

    for value in &path {
        if matches!(value, StoredValue::Null) {
            return Ok(StoredValue::Null);
        }
    }

    if path.is_empty() {
        return match &json_value {
            serde_json::Value::Object(_) | serde_json::Value::Array(_) => {
                Ok(StoredValue::Jsonb(format_jsonb_pg(&json_value)?))
            }
            _ => Err(Error::Other("cannot set path in scalar".to_owned())),
        };
    }

    set_at_path(&mut json_value, &path, new_value, create_missing, 0)?;
    Ok(StoredValue::Jsonb(format_jsonb_pg(&json_value)?))
}

pub(in super::super) fn eval_jsonb_insert_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    let mut iter = args.into_iter();
    let json_str = match iter.next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb as first argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };
    let path = match iter.next() {
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(StoredValue::Array(values)) => values,
        Some(StoredValue::Text(value)) => parse_jsonb_set_text_path(&value)?,
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires array path as second argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
        None => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires array path as second argument",
                function_name
            )));
        }
    };
    let new_value = match iter.next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => {
            serde_json::from_str(&value).unwrap_or(serde_json::Value::String(value))
        }
        Some(StoredValue::Int32(value)) => serde_json::Value::Number(value.into()),
        Some(StoredValue::Int64(value)) => serde_json::Value::Number(value.into()),
        Some(StoredValue::Boolean(value)) => serde_json::Value::Bool(value),
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(other) => serde_json::Value::String(stored_value_to_string(&other)?),
        None => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires new value as third argument",
                function_name
            )));
        }
    };
    let insert_after = match iter.next() {
        Some(StoredValue::Boolean(value)) => value,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(_) | None => false,
    };

    let mut json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    fn insert_at_path(
        value: &mut serde_json::Value,
        path: &[StoredValue],
        new_value: serde_json::Value,
        insert_after: bool,
        path_offset: usize,
    ) -> Result<bool> {
        if path.is_empty() {
            return Ok(false);
        }
        if path_offset >= MAX_JSON_PATH_RECURSION_DEPTH {
            return Err(Error::Other("json path is too deep".to_owned()));
        }
        let key = match &path[0] {
            StoredValue::Text(value) => value.clone(),
            other => stored_value_to_string(other)?,
        };
        match value {
            serde_json::Value::Object(values) => {
                if path.len() == 1 {
                    if values.contains_key(&key) {
                        return Err(Error::Other(jsonb_insert_existing_key_message()));
                    }
                    values.insert(key, new_value);
                    return Ok(true);
                } else if let Some(child) = values.get_mut(&key) {
                    return insert_at_path(
                        child,
                        &path[1..],
                        new_value,
                        insert_after,
                        path_offset + 1,
                    );
                }
            }
            serde_json::Value::Array(values) => {
                let raw_index = key
                    .parse::<isize>()
                    .map_err(|_| Error::Other(jsonb_path_not_integer_message(path_offset, &key)))?;
                let len = values.len();
                let access_index = if raw_index >= 0 {
                    ((raw_index as usize) < len).then_some(raw_index as usize)
                } else {
                    let abs = raw_index.unsigned_abs();
                    if abs <= len { Some(len - abs) } else { None }
                };
                let insert_index = if raw_index >= 0 {
                    let index = raw_index as usize;
                    if index >= len {
                        len
                    } else if insert_after {
                        index + 1
                    } else {
                        index
                    }
                } else {
                    let abs = raw_index.unsigned_abs();
                    if abs > len {
                        0
                    } else {
                        let index = len - abs;
                        if insert_after { index + 1 } else { index }
                    }
                };
                if path.len() == 1 {
                    values.insert(insert_index, new_value);
                    return Ok(true);
                } else if let Some(index) = access_index {
                    return insert_at_path(
                        &mut values[index],
                        &path[1..],
                        new_value,
                        insert_after,
                        path_offset + 1,
                    );
                }
            }
            _ => {
                if path_offset == 0 {
                    return Err(Error::Other("cannot set path in scalar".to_owned()));
                }
            }
        }
        Ok(false)
    }

    for value in &path {
        if matches!(value, StoredValue::Null) {
            return Ok(StoredValue::Null);
        }
    }

    if path.is_empty() {
        return match json_value {
            serde_json::Value::Object(_) | serde_json::Value::Array(_) => {
                Ok(StoredValue::Jsonb(format_jsonb_pg(&json_value)?))
            }
            _ => Err(Error::Other("cannot set path in scalar".to_owned())),
        };
    }

    insert_at_path(&mut json_value, &path, new_value, insert_after, 0)?;
    Ok(StoredValue::Jsonb(format_jsonb_pg(&json_value)?))
}

pub(in super::super) fn eval_json_exists_function(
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
    let json_str = match iter.next().unwrap() {
        StoredValue::Text(value) | StoredValue::Json(value) | StoredValue::Jsonb(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(&other)?,
    };
    let key = match iter.next().unwrap() {
        StoredValue::Text(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(&other)?,
    };

    let json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;
    Ok(StoredValue::Boolean(jsonb_exists(&json_value, &key)))
}

pub(in super::super) fn eval_json_exists_any_function(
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
    let json_str = match iter.next().unwrap() {
        StoredValue::Text(value) | StoredValue::Json(value) | StoredValue::Jsonb(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(&other)?,
    };
    let keys = iter.next().unwrap();

    let json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    let exists_any = match keys {
        StoredValue::Array(values) => {
            if values
                .iter()
                .all(|value| matches!(value, StoredValue::Null | StoredValue::Text(_)))
            {
                jsonb_exists_any(
                    &json_value,
                    values.iter().filter_map(|value| match value {
                        StoredValue::Text(value) => Some(value.as_str()),
                        _ => None,
                    }),
                )
            } else {
                let mut found = false;
                for value in values {
                    if let StoredValue::Null = &value {
                        continue;
                    }
                    let key = match value {
                        StoredValue::Text(value) => value,
                        other => stored_value_to_string(&other)?,
                    };
                    if jsonb_exists(&json_value, &key) {
                        found = true;
                        break;
                    }
                }
                found
            }
        }
        StoredValue::Null => return Ok(StoredValue::Null),
        other => jsonb_exists(&json_value, &stored_value_to_string(&other)?),
    };

    Ok(StoredValue::Boolean(exists_any))
}

pub(in super::super) fn eval_json_exists_all_function(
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
    let json_str = match iter.next().unwrap() {
        StoredValue::Text(value) | StoredValue::Json(value) | StoredValue::Jsonb(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(&other)?,
    };
    let keys = iter.next().unwrap();

    let json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    let exists_all = match keys {
        StoredValue::Array(values) => {
            if values
                .iter()
                .all(|value| matches!(value, StoredValue::Null | StoredValue::Text(_)))
            {
                jsonb_exists_all(
                    &json_value,
                    values.iter().filter_map(|value| match value {
                        StoredValue::Text(value) => Some(value.as_str()),
                        _ => None,
                    }),
                )
            } else {
                let mut all_present = true;
                for value in values {
                    if let StoredValue::Null = &value {
                        continue;
                    }
                    let key = match value {
                        StoredValue::Text(value) => value,
                        other => stored_value_to_string(&other)?,
                    };
                    if !jsonb_exists(&json_value, &key) {
                        all_present = false;
                        break;
                    }
                }
                all_present
            }
        }
        StoredValue::Null => return Ok(StoredValue::Null),
        other => jsonb_exists(&json_value, &stored_value_to_string(&other)?),
    };

    Ok(StoredValue::Boolean(exists_all))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nested_json_object(depth: usize) -> String {
        let mut json = "0".to_owned();
        for _ in 0..depth {
            json = format!("{{\"a\":{}}}", json);
        }
        json
    }

    fn repeated_json_path(depth: usize) -> StoredValue {
        StoredValue::Array(
            (0..depth)
                .map(|_| StoredValue::Text("a".to_owned()))
                .collect(),
        )
    }

    fn deeply_nested_array(depth: usize) -> StoredValue {
        let mut value = StoredValue::Int32(1);
        for _ in 0..depth {
            value = StoredValue::Array(vec![value]);
        }
        value
    }

    #[test]
    fn jsonb_set_and_insert_reject_excessive_path_depth() {
        let deep_json = StoredValue::Jsonb(nested_json_object(MAX_JSON_PATH_RECURSION_DEPTH + 1));
        let deep_path = repeated_json_path(MAX_JSON_PATH_RECURSION_DEPTH + 1);

        let err = eval_jsonb_set_function(
            "jsonb_set",
            vec![
                deep_json.clone(),
                deep_path.clone(),
                StoredValue::Jsonb("1".to_owned()),
            ],
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "json path is too deep");

        let err = eval_jsonb_insert_function(
            "jsonb_insert",
            vec![deep_json, deep_path, StoredValue::Jsonb("1".to_owned())],
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "json path is too deep");
    }

    #[test]
    fn json_recursive_helpers_reject_excessive_depth() {
        let deep_array = deeply_nested_array(MAX_JSON_RECURSION_DEPTH + 1);
        let err = eval_to_json_function("to_jsonb", vec![deep_array], true).unwrap_err();
        assert_eq!(err.to_string(), "json value is too deep");

        let deep_json = nested_json_object(MAX_JSON_RECURSION_DEPTH + 1);
        let parsed = serde_json::from_str::<serde_json::Value>(&deep_json).unwrap();
        let err = format_jsonb_pg(&parsed).unwrap_err();
        assert_eq!(err.to_string(), "json value is too deep");

        let err = jsonb_values_equal(&deep_json, &deep_json).unwrap_err();
        assert_eq!(err.to_string(), "json value is too deep");

        let err = eval_jsonb_strip_nulls_function(
            "jsonb_strip_nulls",
            vec![
                StoredValue::Jsonb(deep_json.clone()),
                StoredValue::Boolean(true),
            ],
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "json value is too deep");

        let err = eval_json_access_function(
            "jsonb #-",
            vec![
                StoredValue::Jsonb(deep_json),
                repeated_json_path(MAX_JSON_PATH_RECURSION_DEPTH + 1),
            ],
            InternalJsonAccessOp::HashMinus,
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "json path is too deep");
    }

    #[test]
    fn jsonb_set_empty_path_returns_original_value_and_insert_keeps_existing_behavior() {
        assert_eq!(
            eval_jsonb_set_function(
                "jsonb_set",
                vec![
                    StoredValue::Jsonb("{\"a\":1}".to_owned()),
                    StoredValue::Array(vec![]),
                    StoredValue::Jsonb("2".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Jsonb("{\"a\": 1}".to_owned())
        );
        assert_eq!(
            eval_jsonb_set_function(
                "jsonb_set",
                vec![
                    StoredValue::Jsonb("1".to_owned()),
                    StoredValue::Array(vec![]),
                    StoredValue::Jsonb("2".to_owned()),
                ],
            )
            .unwrap_err()
            .to_string(),
            "cannot set path in scalar"
        );
        assert_eq!(
            eval_jsonb_insert_function(
                "jsonb_insert",
                vec![
                    StoredValue::Jsonb("{\"a\":1}".to_owned()),
                    StoredValue::Array(vec![]),
                    StoredValue::Jsonb("2".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Jsonb("{\"a\": 1}".to_owned())
        );

        let err = eval_jsonb_insert_function(
            "jsonb_insert",
            vec![
                StoredValue::Jsonb("1".to_owned()),
                StoredValue::Array(vec![]),
                StoredValue::Jsonb("2".to_owned()),
            ],
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "cannot set path in scalar");
    }

    #[test]
    fn jsonb_set_rejects_non_integer_array_path_with_pg_like_message() {
        let err = eval_jsonb_set_function(
            "jsonb_set",
            vec![
                StoredValue::Jsonb("[1,2,3]".to_owned()),
                StoredValue::Array(vec![StoredValue::Text("x".to_owned())]),
                StoredValue::Jsonb("42".to_owned()),
            ],
        )
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            r#"path element at position 1 is not an integer: "x""#
        );
    }

    #[test]
    fn json_build_object_rejects_outputs_above_scalar_limit() {
        for jsonb_output in [false, true] {
            let err = eval_json_build_object_function(
                "json_build_object",
                vec![
                    StoredValue::Text("k".to_owned()),
                    StoredValue::Text("a".repeat(MAX_STRING_OUTPUT_BYTES)),
                ],
                jsonb_output,
            )
            .unwrap_err();
            assert!(err.to_string().contains("requested length too large"));
        }
    }

    #[test]
    fn json_build_array_rejects_outputs_above_scalar_limit() {
        let err = eval_json_build_array_function(
            "json_build_array",
            vec![
                StoredValue::Text("a".repeat(MAX_STRING_OUTPUT_BYTES / 2 + 1)),
                StoredValue::Text("b".repeat(MAX_STRING_OUTPUT_BYTES / 2 + 1)),
            ],
            false,
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
    }

    #[test]
    fn format_jsonb_pg_str_formats_nested_json_and_preserves_invalid_input() {
        assert_eq!(
            format_jsonb_pg_str(r#"{"b":{"d":1,"c":2},"a":[3,2]}"#),
            r#"{"a": [3, 2], "b": {"c": 2, "d": 1}}"#
        );
        assert_eq!(format_jsonb_pg_str("not json"), "not json");
    }

    #[test]
    fn parse_pg_text_array_literal_rejects_trailing_junk_after_quoted_items() {
        assert_eq!(
            parse_pg_text_array_literal("{\"a\",NULL,\"b,c\"}").unwrap(),
            vec![Some("a".to_owned()), None, Some("b,c".to_owned())]
        );
        parse_pg_text_array_literal("{\"a\"b}").unwrap_err();
        parse_pg_text_array_literal("{,}").unwrap_err();
    }
}

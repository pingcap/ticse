use super::super::*;

// PostgreSQL SQL years have no year zero; Chrono uses astronomical year
// numbering.
fn sql_year_to_chrono_year(function_name: &str, temporal_kind: &str, year: i32) -> Result<i32> {
    if year == 0 {
        return Err(Error::Other(format!(
            "DB9 function '{}' {} field value out of range",
            function_name, temporal_kind
        )));
    }

    if year < 0 {
        return year.checked_add(1).ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' {} field value out of range",
                function_name, temporal_kind
            ))
        });
    }

    Ok(year)
}

pub(in super::super) fn eval_date_part_function(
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
    let field = match iter.next().unwrap() {
        StoredValue::Text(value) => value.trim().to_uppercase(),
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let out = match iter.next().unwrap() {
        StoredValue::Timestamp(timestamp) => {
            let dt = Utc
                .timestamp_millis_opt(timestamp)
                .single()
                .ok_or_else(|| Error::Other("invalid DB9 timestamp value".to_owned()))?;

            match field.as_str() {
                "YEAR" => dt.year() as f64,
                "MONTH" => dt.month() as f64,
                "DAY" => dt.day() as f64,
                "HOUR" => dt.hour() as f64,
                "MINUTE" => dt.minute() as f64,
                "SECOND" => dt.second() as f64 + f64::from(dt.timestamp_subsec_millis()) / 1000.0,
                "DOW" => dt.weekday().num_days_from_sunday() as f64,
                "DOY" => dt.ordinal() as f64,
                "WEEK" => dt.iso_week().week() as f64,
                "QUARTER" => ((dt.month() - 1) / 3 + 1) as f64,
                "EPOCH" => timestamp as f64 / 1000.0,
                _ => {
                    return Err(Error::Other(format!(
                        "DB9 function '{}' does not support field '{}'",
                        function_name, field
                    )));
                }
            }
        }
        StoredValue::Interval(interval) => {
            extract_interval_date_part(function_name, &field, &interval)?
        }
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };

    Ok(StoredValue::Float64(out))
}

pub(in super::super) fn eval_date_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| match value {
        StoredValue::Null => Ok(StoredValue::Null),
        StoredValue::Date(value) => Ok(StoredValue::Date(value)),
        StoredValue::Timestamp(value) => {
            timestamp_millis_to_date_days(value).map(StoredValue::Date)
        }
        StoredValue::Text(value) => parse_date_days(&value).map(StoredValue::Date),
        other => Err(Error::Other(format!(
            "DB9 function '{}' cannot convert {} to date",
            function_name,
            stored_value_pg_display_name(&other)
        ))),
    })
}

pub(in super::super) fn eval_make_date_function(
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
    let year = integer_value_as_i32(function_name, "year", iter.next().unwrap())?;
    let month = integer_value_as_i32(function_name, "month", iter.next().unwrap())?;
    let day = integer_value_as_i32(function_name, "day", iter.next().unwrap())?;
    let (Some(year), Some(month), Some(day)) = (year, month, day) else {
        return Ok(StoredValue::Null);
    };

    let year = sql_year_to_chrono_year(function_name, "date", year)?;
    let date =
        chrono::NaiveDate::from_ymd_opt(year, month as u32, day as u32).ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' date field value out of range",
                function_name
            ))
        })?;
    naive_date_to_days(date).map(StoredValue::Date)
}

pub(in super::super) fn eval_make_time_function(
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
    let hour = integer_value_as_i32(function_name, "hour", iter.next().unwrap())?;
    let minute = integer_value_as_i32(function_name, "minute", iter.next().unwrap())?;
    let second = numeric_value_as_f64_strict(function_name, "second", iter.next().unwrap())?;
    let (Some(hour), Some(minute), Some(second)) = (hour, minute, second) else {
        return Ok(StoredValue::Null);
    };

    let time_micros = time_fields_to_micros(function_name, "time", hour, minute, second)?;
    if !(0..=86_400_000_000).contains(&time_micros) {
        return Err(Error::Other(format!(
            "DB9 function '{}' time field value out of range",
            function_name
        )));
    }
    Ok(StoredValue::Time(time_micros))
}

pub(in super::super) fn eval_make_timestamp_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 6 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 6 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let year = integer_value_as_i32(function_name, "year", iter.next().unwrap())?;
    let month = integer_value_as_i32(function_name, "month", iter.next().unwrap())?;
    let day = integer_value_as_i32(function_name, "day", iter.next().unwrap())?;
    let hour = integer_value_as_i32(function_name, "hour", iter.next().unwrap())?;
    let minute = integer_value_as_i32(function_name, "minute", iter.next().unwrap())?;
    let second = numeric_value_as_f64_strict(function_name, "second", iter.next().unwrap())?;
    let (Some(year), Some(month), Some(day), Some(hour), Some(minute), Some(second)) =
        (year, month, day, hour, minute, second)
    else {
        return Ok(StoredValue::Null);
    };

    let time_micros = time_fields_to_micros(function_name, "time", hour, minute, second)?;
    if !(0..=86_400_000_000).contains(&time_micros) {
        return Err(Error::Other(format!(
            "DB9 function '{}' time field value out of range",
            function_name
        )));
    }

    let carry_days = time_micros / 86_400_000_000;
    let day_time_micros = time_micros % 86_400_000_000;
    let seconds = (day_time_micros / 1_000_000) as u32;
    let micros = (day_time_micros % 1_000_000) as u32;
    let year = sql_year_to_chrono_year(function_name, "date", year)?;
    let timestamp = chrono::NaiveDate::from_ymd_opt(year, month as u32, day as u32)
        .and_then(|date| date.checked_add_signed(chrono::Duration::days(carry_days)))
        .and_then(|date| {
            date.and_hms_micro_opt(seconds / 3600, (seconds % 3600) / 60, seconds % 60, micros)
        })
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' date field value out of range",
                function_name
            ))
        })?;
    Ok(StoredValue::Timestamp(
        timestamp.and_utc().timestamp_millis(),
    ))
}

pub(in super::super) fn eval_to_timestamp_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 1 {
        return Err(Error::Other(format!(
            "DB9 function '{}' text+format form is not supported yet",
            function_name
        )));
    }

    let epoch_seconds =
        numeric_value_as_f64_strict(function_name, "epoch", args.into_iter().next().unwrap())?;
    let Some(epoch_seconds) = epoch_seconds else {
        return Ok(StoredValue::Null);
    };
    if epoch_seconds.is_nan() {
        return Err(Error::Other(format!(
            "DB9 function '{}' timestamp cannot be NaN",
            function_name
        )));
    }
    if epoch_seconds == f64::INFINITY {
        return Ok(StoredValue::Timestamp(i64::MAX));
    }
    if epoch_seconds == f64::NEG_INFINITY {
        return Ok(StoredValue::Timestamp(i64::MIN));
    }
    if !epoch_seconds.is_finite() {
        return Err(Error::Other(format!(
            "DB9 function '{}' timestamp out of range",
            function_name
        )));
    }

    let seconds = epoch_seconds.floor();
    let nanos = ((epoch_seconds - seconds) * 1_000_000_000.0).trunc() as u32;
    let dt = Utc
        .timestamp_opt(seconds as i64, nanos)
        .single()
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' timestamp out of range",
                function_name
            ))
        })?;
    Ok(StoredValue::Timestamp(dt.timestamp_millis()))
}

pub(in super::super) fn eval_make_interval_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() > 7 {
        return Err(Error::Other(format!(
            "DB9 function '{}' accepts at most 7 args, got {}",
            function_name,
            args.len()
        )));
    }

    let years = interval_field_i32(function_name, "years", args.first())?;
    let months = interval_field_i32(function_name, "months", args.get(1))?;
    let weeks = interval_field_i32(function_name, "weeks", args.get(2))?;
    let days = interval_field_i32(function_name, "days", args.get(3))?;
    let hours = interval_field_i32(function_name, "hours", args.get(4))?;
    let mins = interval_field_i32(function_name, "mins", args.get(5))?;
    let (Some(years), Some(months), Some(weeks), Some(days), Some(hours), Some(mins)) =
        (years, months, weeks, days, hours, mins)
    else {
        return Ok(StoredValue::Null);
    };

    let seconds = if args.len() >= 7 {
        let Some(value) = numeric_value_as_f64_named(function_name, "secs", args[6].clone())?
        else {
            return Ok(StoredValue::Null);
        };
        if !value.is_finite() {
            return Err(Error::Other(format!(
                "DB9 function '{}' secs must be finite",
                function_name
            )));
        }
        value
    } else {
        0.0
    };

    let months = years
        .checked_mul(12)
        .and_then(|value| value.checked_add(months))
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' month fields overflowed",
                function_name
            ))
        })?;

    let mut millis = 0_i64;
    millis = checked_add_interval_millis(
        function_name,
        millis,
        i64::from(weeks),
        7 * 24 * 60 * 60 * 1000,
        "weeks",
    )?;
    millis = checked_add_interval_millis(
        function_name,
        millis,
        i64::from(days),
        24 * 60 * 60 * 1000,
        "days",
    )?;
    millis = checked_add_interval_millis(
        function_name,
        millis,
        i64::from(hours),
        60 * 60 * 1000,
        "hours",
    )?;
    millis =
        checked_add_interval_millis(function_name, millis, i64::from(mins), 60 * 1000, "mins")?;
    millis = millis
        .checked_add(seconds_to_interval_millis(function_name, seconds)?)
        .ok_or_else(|| Error::Other(format!("DB9 function '{}' secs overflowed", function_name)))?;

    Ok(StoredValue::Interval(StoredIntervalValue {
        months,
        millis,
    }))
}

pub(in super::super) fn eval_age_function(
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

    if args.iter().any(StoredValue::is_null) {
        return Ok(StoredValue::Null);
    }

    let end_ts = stored_value_to_naive_datetime(function_name, &args[0])?;
    let start_ts = stored_value_to_naive_datetime(function_name, &args[1])?;

    Ok(StoredValue::Interval(age_interval(
        function_name,
        end_ts,
        start_ts,
    )?))
}

pub(in super::super) fn eval_to_char_function(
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
    let value = iter.next().unwrap();
    let pattern = match iter.next().unwrap() {
        StoredValue::Text(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => {
            return Err(Error::Other(format!(
                "DB9 function '{}' format must be text, got {}",
                function_name,
                stored_value_pg_display_name(&other)
            )));
        }
    };

    if matches!(value, StoredValue::Null) {
        return Ok(StoredValue::Null);
    }

    let dt = stored_value_to_naive_datetime(function_name, &value)?;
    let chrono_pattern = to_char_chrono_pattern(function_name, &pattern)?;
    Ok(StoredValue::Text(dt.format(&chrono_pattern).to_string()))
}

fn to_char_chrono_pattern(function_name: &str, pattern: &str) -> Result<String> {
    const TOKENS: [(&str, &str); 6] = [
        ("HH24", "%H"),
        ("YYYY", "%Y"),
        ("MM", "%m"),
        ("DD", "%d"),
        ("MI", "%M"),
        ("SS", "%S"),
    ];

    let mut out = String::with_capacity(pattern.len());
    let mut i = 0;
    let mut in_quotes = false;
    while i < pattern.len() {
        let rest = &pattern[i..];
        if rest.starts_with('"') {
            in_quotes = !in_quotes;
            i += 1;
            continue;
        }

        if !in_quotes {
            if let Some(&(token, replacement)) =
                TOKENS.iter().find(|(token, _)| rest.starts_with(*token))
            {
                out.push_str(replacement);
                i += token.len();
                continue;
            }
        }

        let ch = rest.chars().next().expect("non-empty pattern suffix");
        if ch == '%' {
            out.push_str("%%");
        } else {
            out.push(ch);
        }
        i += ch.len_utf8();
    }

    if in_quotes {
        return Err(Error::Other(format!(
            "DB9 function '{}' has an unterminated to_char literal",
            function_name
        )));
    }

    Ok(out)
}

pub(in super::super) fn eval_date_trunc_function(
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
    let field = match iter.next().unwrap() {
        StoredValue::Text(value) => value.trim().to_lowercase(),
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let timestamp = match iter.next().unwrap() {
        StoredValue::Timestamp(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };

    if field == "second" {
        return Ok(StoredValue::Timestamp(timestamp.div_euclid(1000) * 1000));
    }

    let dt = Utc
        .timestamp_millis_opt(timestamp)
        .single()
        .ok_or_else(|| Error::Other("invalid DB9 timestamp value".to_owned()))?;

    let truncated = match field.as_str() {
        "year" => chrono::NaiveDate::from_ymd_opt(dt.year(), 1, 1)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to year".to_owned()))?
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to year".to_owned()))?
            .and_utc(),
        "month" => chrono::NaiveDate::from_ymd_opt(dt.year(), dt.month(), 1)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to month".to_owned()))?
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to month".to_owned()))?
            .and_utc(),
        "day" => chrono::NaiveDate::from_ymd_opt(dt.year(), dt.month(), dt.day())
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to day".to_owned()))?
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to day".to_owned()))?
            .and_utc(),
        "hour" => chrono::NaiveDate::from_ymd_opt(dt.year(), dt.month(), dt.day())
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to hour".to_owned()))?
            .and_hms_opt(dt.hour(), 0, 0)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to hour".to_owned()))?
            .and_utc(),
        "minute" => chrono::NaiveDate::from_ymd_opt(dt.year(), dt.month(), dt.day())
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to minute".to_owned()))?
            .and_hms_opt(dt.hour(), dt.minute(), 0)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to minute".to_owned()))?
            .and_utc(),
        _ => {
            return Err(Error::Other(format!(
                "DB9 function '{}' does not support field '{}'",
                function_name, field
            )));
        }
    };

    Ok(StoredValue::Timestamp(truncated.timestamp_millis()))
}

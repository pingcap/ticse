use super::super::*;

pub(in super::super) fn array_element_matches(
    left: &StoredValue,
    right: &StoredValue,
) -> Result<bool> {
    if left.is_null() && right.is_null() {
        return Ok(true);
    }
    Ok(matches!(values_equal(left, right)?, Some(true)))
}

fn function_not_found(function_name: &str, arg_types: impl Into<String>) -> Error {
    Error::Other(format!(
        "function {}({}) does not exist",
        function_name,
        arg_types.into()
    ))
}

fn array_contains_element_like_pg(
    container: &[StoredValue],
    candidate: &StoredValue,
) -> Result<bool> {
    match candidate {
        StoredValue::Array(values) => {
            for value in values {
                if !array_contains_element_like_pg(container, value)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        StoredValue::Null => Ok(false),
        _ => {
            for value in container {
                match value {
                    StoredValue::Array(values) => {
                        if array_contains_element_like_pg(values, candidate)? {
                            return Ok(true);
                        }
                    }
                    StoredValue::Null => continue,
                    _ if array_element_matches(value, candidate)? => return Ok(true),
                    _ => {}
                }
            }
            Ok(false)
        }
    }
}

pub(in super::super) fn arrays_overlap_like_pg(
    left: &[StoredValue],
    right: &[StoredValue],
) -> Result<bool> {
    for right_value in right {
        match right_value {
            StoredValue::Array(values) => {
                if arrays_overlap_like_pg(left, values)? {
                    return Ok(true);
                }
            }
            StoredValue::Null => continue,
            _ if array_contains_element_like_pg(left, right_value)? => return Ok(true),
            _ => {}
        }
    }
    Ok(false)
}

pub(in super::super) fn array_dimension_arg(value: Option<StoredValue>) -> Option<i32> {
    match value {
        Some(StoredValue::Int32(value)) => Some(value),
        Some(StoredValue::Int64(value)) => i32::try_from(value).ok(),
        None => Some(1),
        _ => None,
    }
}

pub(in super::super) fn eval_make_array_function(args: Vec<StoredValue>) -> Result<StoredValue> {
    Ok(StoredValue::Array(args))
}

fn array_length_at_dimension(values: &[StoredValue], dim: i32) -> Option<i32> {
    if dim <= 0 {
        return None;
    }
    if values.is_empty() {
        return None;
    }
    if dim == 1 {
        return i32::try_from(values.len()).ok();
    }

    let mut expected = None;
    let mut saw_nested = false;
    for value in values {
        match value {
            StoredValue::Array(nested) => {
                saw_nested = true;
                let length = array_length_at_dimension(nested, dim - 1)?;
                if expected.is_some_and(|previous| previous != length) {
                    return None;
                }
                expected = Some(length);
            }
            StoredValue::Null => return None,
            _ => return None,
        }
    }

    saw_nested.then_some(expected).flatten()
}

fn array_cardinality(values: &[StoredValue]) -> Option<i32> {
    let mut count = 0_i32;
    for value in values {
        let addend = match value {
            StoredValue::Array(nested) => array_cardinality(nested)?,
            _ => 1,
        };
        count = count.checked_add(addend)?;
    }
    Some(count)
}

pub(in super::super) fn eval_array_length_function(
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
    let array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let Some(dim) = array_dimension_arg(iter.next()) else {
        return Ok(StoredValue::Null);
    };
    Ok(array_length_at_dimension(&array, dim)
        .map(StoredValue::Int32)
        .unwrap_or(StoredValue::Null))
}

pub(in super::super) fn eval_array_upper_function(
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
    let array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let Some(dim) = array_dimension_arg(iter.next()) else {
        return Ok(StoredValue::Null);
    };
    Ok(array_length_at_dimension(&array, dim)
        .filter(|length| *length > 0)
        .map(StoredValue::Int32)
        .unwrap_or(StoredValue::Null))
}

pub(in super::super) fn eval_array_lower_function(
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
    let array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let Some(dim) = array_dimension_arg(iter.next()) else {
        return Ok(StoredValue::Null);
    };
    Ok(array_length_at_dimension(&array, dim)
        .filter(|length| *length > 0)
        .map(|_| StoredValue::Int32(1))
        .unwrap_or(StoredValue::Null))
}

pub(in super::super) fn eval_cardinality_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| match value {
        StoredValue::Array(values) => Ok(array_cardinality(&values)
            .map(StoredValue::Int32)
            .unwrap_or(StoredValue::Null)),
        _ => Ok(StoredValue::Null),
    })
}

pub(in super::super) fn eval_array_position_function(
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
    let array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let needle = iter.next().unwrap();
    for (index, value) in array.iter().enumerate() {
        if array_element_matches(value, &needle)? {
            return Ok(StoredValue::Int32((index + 1) as i32));
        }
    }
    Ok(StoredValue::Null)
}

pub(in super::super) fn eval_array_cat_function(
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

    fn array_value_element_type_name(values: &[StoredValue]) -> Option<&'static str> {
        values
            .iter()
            .find(|value| !value.is_null())
            .map(stored_value_pg_display_name)
    }

    fn array_value_type_name(values: &[StoredValue]) -> String {
        array_value_element_type_name(values)
            .map(|name| format!("{name}[]"))
            .unwrap_or_else(|| "text[]".to_owned())
    }

    fn array_cat_common_element_type(left: &str, right: &str) -> Option<String> {
        if left == right {
            return Some(left.to_owned());
        }
        match (left, right) {
            ("integer", "bigint") | ("bigint", "integer") => Some("bigint".to_owned()),
            ("integer", "double precision") | ("double precision", "integer") => {
                Some("double precision".to_owned())
            }
            ("bigint", "double precision") | ("double precision", "bigint") => {
                Some("double precision".to_owned())
            }
            ("integer", "numeric") | ("numeric", "integer") => Some("numeric".to_owned()),
            ("bigint", "numeric") | ("numeric", "bigint") => Some("numeric".to_owned()),
            _ => None,
        }
    }

    fn array_cat_arg_signature(value: &StoredValue) -> String {
        match value {
            StoredValue::Array(values) => array_value_type_name(values),
            StoredValue::Null => "unknown".to_owned(),
            other => stored_value_pg_display_name(other).to_owned(),
        }
    }

    let arg_types = args.iter().map(array_cat_arg_signature).collect::<Vec<_>>();
    let mut result = Vec::new();
    let mut has_array = false;
    let mut expected_array_type: Option<String> = None;
    for arg in args {
        match arg {
            StoredValue::Array(values) => {
                if let Some(array_type) = array_value_element_type_name(&values) {
                    match expected_array_type.as_ref() {
                        Some(expected)
                            if array_cat_common_element_type(expected, array_type).is_none() =>
                        {
                            return Err(function_not_found(function_name, arg_types.join(", ")));
                        }
                        Some(expected) => {
                            if let Some(common) =
                                array_cat_common_element_type(expected, array_type)
                            {
                                expected_array_type = Some(common);
                            }
                        }
                        None => expected_array_type = Some(array_type.to_owned()),
                    }
                }
                result.extend(values);
                has_array = true;
            }
            StoredValue::Null => {}
            _ => return Err(function_not_found(function_name, arg_types.join(", "))),
        }
    }
    if !has_array {
        Ok(StoredValue::Null)
    } else {
        Ok(StoredValue::Array(result))
    }
}

pub(in super::super) fn eval_array_append_function(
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
    let mut array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => Vec::new(),
        _ => return Ok(StoredValue::Null),
    };
    array.push(iter.next().unwrap());
    Ok(StoredValue::Array(array))
}

pub(in super::super) fn eval_array_prepend_function(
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
    let mut array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => Vec::new(),
        _ => return Ok(StoredValue::Null),
    };
    array.insert(0, value);
    Ok(StoredValue::Array(array))
}

pub(in super::super) fn eval_array_remove_function(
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
    let array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let needle = iter.next().unwrap();
    let mut result = Vec::with_capacity(array.len());
    for value in array {
        if !array_element_matches(&value, &needle)? {
            result.push(value);
        }
    }
    Ok(StoredValue::Array(result))
}

pub(in super::super) fn eval_array_to_string_function(
    function_name: &str,
    arg_exprs: &[Db9Expr],
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if !(2..=3).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 or 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let elem_type = arg_exprs
        .first()
        .map(|arg| arg.get_return_type().get_elem_type())
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' is missing array arg",
                function_name
            ))
        })?;

    let mut iter = args.into_iter();
    let array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let delimiter = match iter.next().unwrap() {
        StoredValue::Text(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(&other)?,
    };
    let null_text = iter
        .next()
        .map(|value| -> Result<Option<String>> {
            match value {
                StoredValue::Text(value) => Ok(Some(value)),
                StoredValue::Null => Ok(None),
                other => Ok(Some(stored_value_to_string(&other)?)),
            }
        })
        .transpose()?
        .flatten();

    let mut out = String::new();
    let mut first = true;
    append_array_to_string_parts(
        &array,
        elem_type,
        &delimiter,
        null_text.as_deref(),
        &mut out,
        &mut first,
    )?;
    Ok(StoredValue::Text(out))
}

fn append_array_to_string_parts(
    values: &[StoredValue],
    elem_type: &Db9Type,
    delimiter: &str,
    null_text: Option<&str>,
    out: &mut String,
    first: &mut bool,
) -> Result<()> {
    for value in values {
        match value {
            StoredValue::Array(nested) => append_array_to_string_parts(
                nested,
                db9_array_next_nested_elem_type(elem_type),
                delimiter,
                null_text,
                out,
                first,
            )?,
            StoredValue::Null => {
                let Some(rendered) = null_text else {
                    continue;
                };
                append_array_to_string_part(out, first, delimiter, rendered)?;
            }
            other => {
                let rendered = stored_scalar_text(other, elem_type)?;
                append_array_to_string_part(out, first, delimiter, &rendered)?;
            }
        }
    }
    Ok(())
}

fn append_array_to_string_part(
    out: &mut String,
    first: &mut bool,
    delimiter: &str,
    rendered: &str,
) -> Result<()> {
    if !*first {
        check_output_byte_size(out.len().saturating_add(delimiter.len()))?;
        out.push_str(delimiter);
    }
    check_output_byte_size(out.len().saturating_add(rendered.len()))?;
    out.push_str(rendered);
    *first = false;
    Ok(())
}

pub(in super::super) fn eval_string_to_array_function(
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
    let text = match iter.next().unwrap() {
        StoredValue::Text(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(&other)?,
    };
    if text.is_empty() {
        return Ok(StoredValue::Array(Vec::new()));
    }
    let delimiter = match iter.next().unwrap() {
        StoredValue::Text(value) => Some(value),
        StoredValue::Null => None,
        other => Some(stored_value_to_string(&other)?),
    };
    let null_text = iter
        .next()
        .map(|value| -> Result<Option<String>> {
            match value {
                StoredValue::Text(value) => Ok(Some(value)),
                StoredValue::Null => Ok(None),
                other => Ok(Some(stored_value_to_string(&other)?)),
            }
        })
        .transpose()?
        .flatten();

    let parts = match delimiter {
        None => text
            .chars()
            .map(|ch| {
                let part = ch.to_string();
                if null_text
                    .as_ref()
                    .is_some_and(|null_text| &part == null_text)
                {
                    StoredValue::Null
                } else {
                    StoredValue::Text(part)
                }
            })
            .collect(),
        Some(delimiter) if delimiter.is_empty() => {
            if null_text
                .as_ref()
                .is_some_and(|null_text| &text == null_text)
            {
                vec![StoredValue::Null]
            } else {
                vec![StoredValue::Text(text)]
            }
        }
        Some(delimiter) => text
            .split(&delimiter)
            .map(|part| {
                if null_text
                    .as_ref()
                    .is_some_and(|null_text| part == null_text)
                {
                    StoredValue::Null
                } else {
                    StoredValue::Text(part.to_owned())
                }
            })
            .collect(),
    };
    Ok(StoredValue::Array(parts))
}

pub(in super::super) fn eval_array_contains_function(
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

    let left_values = match &left {
        StoredValue::Array(values) => values.as_slice(),
        other => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires array input, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };
    let right_values = match &right {
        StoredValue::Array(values) => values.as_slice(),
        other => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires array input on right, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };

    let result = if contained_by {
        array_contains_element_like_pg(right_values, &left)?
    } else {
        array_contains_element_like_pg(left_values, &right)?
    };
    Ok(StoredValue::Boolean(result))
}

pub(in super::super) fn eval_array_overlap_function(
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
    let left = iter.next().unwrap();
    let right = iter.next().unwrap();

    if left.is_null() || right.is_null() {
        return Ok(StoredValue::Null);
    }

    let left_values = match left {
        StoredValue::Array(values) => values,
        other => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires array operands, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };
    let right_values = match right {
        StoredValue::Array(values) => values,
        other => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires array operands, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };

    Ok(StoredValue::Boolean(arrays_overlap_like_pg(
        &left_values,
        &right_values,
    )?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nested_array() -> StoredValue {
        StoredValue::Array(vec![
            StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
            StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
        ])
    }

    #[test]
    fn array_dimension_functions_support_nested_dimensions() {
        assert_eq!(
            eval_array_length_function("array_length", vec![nested_array(), StoredValue::Int32(1)])
                .unwrap(),
            StoredValue::Int32(2)
        );
        assert_eq!(
            eval_array_length_function("array_length", vec![nested_array(), StoredValue::Int32(2)])
                .unwrap(),
            StoredValue::Int32(2)
        );
        assert_eq!(
            eval_array_upper_function("array_upper", vec![nested_array(), StoredValue::Int32(2)])
                .unwrap(),
            StoredValue::Int32(2)
        );
        assert_eq!(
            eval_array_lower_function("array_lower", vec![nested_array(), StoredValue::Int32(2)])
                .unwrap(),
            StoredValue::Int32(1)
        );
        assert_eq!(
            eval_array_length_function("array_length", vec![nested_array(), StoredValue::Int32(3)])
                .unwrap(),
            StoredValue::Null
        );
        assert_eq!(
            eval_array_length_function(
                "array_length",
                vec![StoredValue::Array(vec![]), StoredValue::Int32(1)]
            )
            .unwrap(),
            StoredValue::Null
        );
        assert_eq!(
            eval_array_length_function("array_length", vec![nested_array(), StoredValue::Int32(0)])
                .unwrap(),
            StoredValue::Null
        );
        assert_eq!(
            eval_array_length_function("array_length", vec![nested_array(), StoredValue::Null])
                .unwrap(),
            StoredValue::Null
        );
        assert_eq!(
            eval_array_length_function(
                "array_length",
                vec![nested_array(), StoredValue::Int64(i64::MAX)]
            )
            .unwrap(),
            StoredValue::Null
        );
        assert_eq!(
            eval_cardinality_function("cardinality", vec![nested_array()]).unwrap(),
            StoredValue::Int32(4)
        );
        assert_eq!(
            eval_cardinality_function(
                "cardinality",
                vec![StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Null]),
                    StoredValue::Array(vec![StoredValue::Int32(3)]),
                ])]
            )
            .unwrap(),
            StoredValue::Int32(3)
        );
        assert_eq!(
            eval_cardinality_function("cardinality", vec![StoredValue::Array(vec![])]).unwrap(),
            StoredValue::Int32(0)
        );
        assert_eq!(
            eval_array_length_function(
                "array_length",
                vec![
                    StoredValue::Array(vec![
                        StoredValue::Array(vec![StoredValue::Int32(1)]),
                        StoredValue::Array(vec![StoredValue::Int32(2), StoredValue::Int32(3)]),
                    ]),
                    StoredValue::Int32(2),
                ]
            )
            .unwrap(),
            StoredValue::Null
        );
        assert_eq!(
            eval_array_length_function(
                "array_length",
                vec![
                    StoredValue::Array(vec![
                        StoredValue::Array(vec![StoredValue::Int32(1)]),
                        StoredValue::Null,
                    ]),
                    StoredValue::Int32(2),
                ]
            )
            .unwrap(),
            StoredValue::Null
        );
    }

    #[test]
    fn test_array_to_string_null_delimiter_returns_null() {
        let expr = Db9Expr::default();
        assert_eq!(
            eval_array_to_string_function(
                "array_to_string",
                &[expr],
                vec![
                    StoredValue::Array(vec![
                        StoredValue::Text("a".into()),
                        StoredValue::Null,
                        StoredValue::Text("b".into()),
                    ]),
                    StoredValue::Null,
                ],
            )
            .unwrap(),
            StoredValue::Null
        );
    }

    #[test]
    fn test_array_to_string_checks_output_size_incrementally() {
        let expr = Db9Expr::default();
        let too_large = "a".repeat(MAX_STRING_OUTPUT_BYTES + 1);
        let err = eval_array_to_string_function(
            "array_to_string",
            &[expr],
            vec![
                StoredValue::Array(vec![StoredValue::Text(too_large)]),
                StoredValue::Text(",".to_owned()),
            ],
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "requested length too large");
    }
}

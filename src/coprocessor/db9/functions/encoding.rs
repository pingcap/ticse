use super::super::*;

pub(in super::super) fn bytea_encode_escape(bytes: &[u8]) -> Result<String> {
    if bytes.iter().all(|&b| b != 0x00 && b != b'\\' && b < 0x80) {
        check_output_byte_size(bytes.len())?;
        return Ok(unsafe { String::from_utf8_unchecked(bytes.to_vec()) });
    }

    let output_len = bytes.iter().fold(0usize, |len, &b| {
        len.saturating_add(match b {
            b'\\' => 2,
            0x00 | 0x80..=0xff => 4,
            _ => 1,
        })
    });
    check_output_byte_size(output_len)?;

    let mut out = Vec::with_capacity(output_len);
    for &b in bytes {
        match b {
            b'\\' => out.extend_from_slice(b"\\\\"),
            0x00 | 0x80..=0xff => {
                out.push(b'\\');
                out.push(b'0' + ((b >> 6) & 0x07));
                out.push(b'0' + ((b >> 3) & 0x07));
                out.push(b'0' + (b & 0x07));
            }
            _ => out.push(b),
        }
    }
    Ok(unsafe { String::from_utf8_unchecked(out) })
}

pub(in super::super) fn bytea_decode_escape(input: &str) -> Result<Vec<u8>> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0usize;
    while idx < bytes.len() {
        if bytes[idx] != b'\\' {
            out.push(bytes[idx]);
            idx += 1;
            continue;
        }

        if idx + 1 >= bytes.len() {
            out.push(b'\\');
            break;
        }

        match bytes[idx + 1] {
            b'\\' => {
                out.push(b'\\');
                idx += 2;
            }
            b'0'..=b'9' => {
                let mut oct = 0u16;
                let mut digits = 0u8;
                let mut j = idx + 1;
                while j < bytes.len() && digits < 3 {
                    let d = bytes[j];
                    if !d.is_ascii_digit() {
                        break;
                    }
                    if d > b'7' {
                        return Err(Error::Other("invalid escape sequence".to_owned()));
                    }
                    oct = (oct << 3) | u16::from(d - b'0');
                    digits += 1;
                    j += 1;
                }
                if digits == 0 || oct > 0xff {
                    return Err(Error::Other("invalid escape sequence".to_owned()));
                }
                out.push(oct as u8);
                idx = j;
            }
            _ => {
                out.push(b'\\');
                idx += 1;
            }
        }
    }
    Ok(out)
}

pub(in super::super) fn eval_md5_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| {
        let bytes = match value {
            StoredValue::Null => return Ok(StoredValue::Null),
            StoredValue::Text(value) => value.into_bytes(),
            StoredValue::Bytes(value) => value,
            other => stored_value_to_string(&other)?.into_bytes(),
        };
        Ok(StoredValue::Text(format!("{:x}", md5::compute(bytes))))
    })
}

pub(in super::super) fn eval_sha256_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    use sha2::{Digest, Sha256};

    eval_unary_function(function_name, args, |value| {
        let bytes = match value {
            StoredValue::Null => return Ok(StoredValue::Null),
            StoredValue::Text(value) => value.into_bytes(),
            StoredValue::Bytes(value) => value,
            other => stored_value_to_string(&other)?.into_bytes(),
        };
        Ok(StoredValue::Bytes(Sha256::digest(bytes).to_vec()))
    })
}

fn pg_quoted_symbol(ch: char) -> String {
    format!("\"{}\"", ch.escape_default())
}

fn pg_quoted_symbol_str(value: &str) -> String {
    format!("\"{}\"", value.escape_default())
}

fn pg_unknown_encoding_error(fmt: &str) -> Error {
    Error::Other(format!(
        "unrecognized encoding: {}",
        pg_quoted_symbol_str(fmt)
    ))
}

fn pg_unknown_digest_algorithm_error(algorithm: &str) -> Error {
    Error::Other(format!(
        "Cannot use {}: No such hash algorithm",
        pg_quoted_symbol_str(algorithm)
    ))
}

fn pg_base64_value(ch: char) -> Option<u8> {
    match ch {
        'A'..='Z' => Some(ch as u8 - b'A'),
        'a'..='z' => Some(ch as u8 - b'a' + 26),
        '0'..='9' => Some(ch as u8 - b'0' + 52),
        '+' => Some(62),
        '/' => Some(63),
        _ => None,
    }
}

fn pg_decode_base64(data: &str) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(data.len() * 3 / 4);
    let mut buf = 0_u32;
    let mut pos = 0;
    let mut end = 0;

    for ch in data.chars() {
        let value = match ch {
            ' ' | '\t' | '\n' | '\r' => continue,
            '=' => {
                if end == 0 {
                    if pos == 2 {
                        end = 1;
                    } else if pos == 3 {
                        end = 2;
                    } else {
                        return Err(Error::Other(
                            "unexpected \"=\" while decoding base64 sequence".to_owned(),
                        ));
                    }
                }
                0
            }
            _ => pg_base64_value(ch).ok_or_else(|| {
                Error::Other(format!(
                    "invalid symbol {} found while decoding base64 sequence",
                    pg_quoted_symbol(ch)
                ))
            })?,
        };

        buf = (buf << 6) + u32::from(value);
        pos += 1;
        if pos == 4 {
            out.push(((buf >> 16) & 255) as u8);
            if end == 0 || end > 1 {
                out.push(((buf >> 8) & 255) as u8);
            }
            if end == 0 || end > 2 {
                out.push((buf & 255) as u8);
            }
            buf = 0;
            pos = 0;
        }
    }

    if pos != 0 {
        return Err(Error::Other("invalid base64 end sequence".to_owned()));
    }

    Ok(out)
}

fn pg_decode_hex_error(err: hex::FromHexError) -> Error {
    match err {
        hex::FromHexError::InvalidHexCharacter { c, .. } => Error::Other(format!(
            "invalid hexadecimal digit: {}",
            pg_quoted_symbol(c)
        )),
        hex::FromHexError::OddLength => {
            Error::Other("invalid hexadecimal data: odd number of digits".to_owned())
        }
        hex::FromHexError::InvalidStringLength => {
            Error::Other("invalid hexadecimal data: invalid string length".to_owned())
        }
    }
}

fn pg_decode_hex(data: &str) -> Result<Vec<u8>> {
    let mut hex_input = String::with_capacity(data.len());
    let mut digits_in_pair = 0usize;

    for ch in data.chars() {
        if ch.is_ascii_whitespace() {
            if digits_in_pair == 1 {
                return Err(Error::Other(format!(
                    "invalid hexadecimal digit: {}",
                    pg_quoted_symbol(ch)
                )));
            }
            continue;
        }

        if !ch.is_ascii_hexdigit() {
            return Err(Error::Other(format!(
                "invalid hexadecimal digit: {}",
                pg_quoted_symbol(ch)
            )));
        }

        hex_input.push(ch);
        digits_in_pair = (digits_in_pair + 1) % 2;
    }

    if digits_in_pair == 1 {
        return Err(Error::Other(
            "invalid hexadecimal data: odd number of digits".to_owned(),
        ));
    }

    hex::decode(hex_input).map_err(pg_decode_hex_error)
}

pub(in super::super) fn eval_encode_function(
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
    let data = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Bytes(value) => value,
        StoredValue::Text(value) => value.into_bytes(),
        other => stored_value_to_string(&other)?.into_bytes(),
    };
    let fmt = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        other => stored_value_to_string(&other)?,
    };

    let out = if fmt.eq_ignore_ascii_case("base64") {
        pg_encode_base64(&data)?
    } else if fmt.eq_ignore_ascii_case("hex") {
        check_output_byte_size(data.len().saturating_mul(2))?;
        hex::encode(&data)
    } else if fmt.eq_ignore_ascii_case("escape") {
        bytea_encode_escape(&data)?
    } else {
        return Err(pg_unknown_encoding_error(&fmt));
    };
    Ok(StoredValue::Text(out))
}

fn pg_encode_base64(data: &[u8]) -> Result<String> {
    let encoded_len = (data.len().saturating_add(2) / 3).saturating_mul(4);
    let newline_count = if encoded_len > 76 {
        (encoded_len - 1) / 76
    } else {
        0
    };
    check_output_byte_size(encoded_len.saturating_add(newline_count))?;

    let encoded = base64::encode(data);
    if encoded.len() <= 76 {
        return Ok(encoded);
    }
    let mut out = String::with_capacity(encoded.len() + encoded.len() / 76);
    for (idx, chunk) in encoded.as_bytes().chunks(76).enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        out.push_str(std::str::from_utf8(chunk).expect("base64 output is ASCII"));
    }
    Ok(out)
}

pub(in super::super) fn eval_decode_function(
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
    let data = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        other => stored_value_to_string(&other)?,
    };
    let fmt = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        other => stored_value_to_string(&other)?,
    };

    let out = if fmt.eq_ignore_ascii_case("base64") {
        pg_decode_base64(&data)?
    } else if fmt.eq_ignore_ascii_case("hex") {
        pg_decode_hex(&data)?
    } else if fmt.eq_ignore_ascii_case("escape") {
        bytea_decode_escape(&data)?
    } else {
        return Err(pg_unknown_encoding_error(&fmt));
    };
    Ok(StoredValue::Bytes(out))
}

pub(in super::super) fn eval_digest_function(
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
    let data = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Bytes(value) => value,
        StoredValue::Text(value) => value.into_bytes(),
        other => stored_value_to_string(&other)?.into_bytes(),
    };
    let algorithm = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        other => stored_value_to_string(&other)?,
    };
    let algorithm_lower = algorithm.to_ascii_lowercase();

    let digest = match algorithm_lower.as_str() {
        "md5" => md5::compute(&data).0.to_vec(),
        "sha1" => {
            use sha1::{Digest as Sha1Digest, Sha1};
            Sha1::digest(&data).to_vec()
        }
        "sha224" => {
            use sha2::{Digest, Sha224};
            Sha224::digest(&data).to_vec()
        }
        "sha256" => {
            use sha2::{Digest, Sha256};
            Sha256::digest(&data).to_vec()
        }
        "sha384" => {
            use sha2::{Digest, Sha384};
            Sha384::digest(&data).to_vec()
        }
        "sha512" => {
            use sha2::{Digest, Sha512};
            Sha512::digest(&data).to_vec()
        }
        _ => return Err(pg_unknown_digest_algorithm_error(&algorithm)),
    };

    Ok(StoredValue::Bytes(digest))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_matches_pg_base64_and_hex_edge_semantics() {
        assert_eq!(
            eval_encode_function(
                "encode",
                vec![
                    StoredValue::Bytes(vec![0; 58]),
                    StoredValue::Text("base64".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Text(format!("{}\nAA==", "A".repeat(76)))
        );
        assert_eq!(
            eval_decode_function(
                "decode",
                vec![
                    StoredValue::Text("QQ==".to_owned()),
                    StoredValue::Text("base64".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Bytes(vec![b'A'])
        );
        assert_eq!(
            eval_decode_function(
                "decode",
                vec![
                    StoredValue::Text("QQ=Q".to_owned()),
                    StoredValue::Text("base64".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Bytes(vec![b'A'])
        );
        assert_eq!(
            eval_decode_function(
                "decode",
                vec![
                    StoredValue::Text("QQ==AA==".to_owned()),
                    StoredValue::Text("base64".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Bytes(vec![b'A', 0])
        );
        assert_eq!(
            eval_decode_function(
                "decode",
                vec![
                    StoredValue::Text("QQ==A===".to_owned()),
                    StoredValue::Text("base64".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Bytes(vec![b'A', 0])
        );
        assert_eq!(
            eval_decode_function(
                "decode",
                vec![
                    StoredValue::Text("QQ==AAAA".to_owned()),
                    StoredValue::Text("base64".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Bytes(vec![b'A', 0])
        );
        assert_eq!(
            eval_decode_function(
                "decode",
                vec![
                    StoredValue::Text("\\x61".to_owned()),
                    StoredValue::Text("hex".to_owned()),
                ],
            )
            .unwrap_err()
            .to_string(),
            "invalid hexadecimal digit: \"\\\\\""
        );
        assert_eq!(
            eval_decode_function(
                "decode",
                vec![
                    StoredValue::Text(" 61 ".to_owned()),
                    StoredValue::Text("hex".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Bytes(vec![0x61])
        );
        assert_eq!(
            eval_decode_function(
                "decode",
                vec![
                    StoredValue::Text("61 62".to_owned()),
                    StoredValue::Text("hex".to_owned()),
                ],
            )
            .unwrap(),
            StoredValue::Bytes(b"ab".to_vec())
        );
        assert_eq!(
            eval_decode_function(
                "decode",
                vec![
                    StoredValue::Text("6 1".to_owned()),
                    StoredValue::Text("hex".to_owned()),
                ],
            )
            .unwrap_err()
            .to_string(),
            "invalid hexadecimal digit: \" \""
        );
        assert_eq!(
            eval_decode_function(
                "decode",
                vec![
                    StoredValue::Text("QQ=".to_owned()),
                    StoredValue::Text("base64".to_owned()),
                ],
            )
            .unwrap_err()
            .to_string(),
            "invalid base64 end sequence"
        );
        for input in ["QQ====", "QQ==AA"] {
            assert_eq!(
                eval_decode_function(
                    "decode",
                    vec![
                        StoredValue::Text(input.to_owned()),
                        StoredValue::Text("base64".to_owned()),
                    ],
                )
                .unwrap_err()
                .to_string(),
                "invalid base64 end sequence"
            );
        }
        assert_eq!(
            eval_decode_function(
                "decode",
                vec![
                    StoredValue::Text("Q=Q=".to_owned()),
                    StoredValue::Text("base64".to_owned()),
                ],
            )
            .unwrap_err()
            .to_string(),
            "unexpected \"=\" while decoding base64 sequence"
        );
    }

    #[test]
    fn encode_rejects_outputs_above_scalar_limit_before_allocating() {
        let err = eval_encode_function(
            "encode",
            vec![
                StoredValue::Bytes(vec![0; MAX_STRING_OUTPUT_BYTES / 2 + 1]),
                StoredValue::Text("hex".to_owned()),
            ],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));

        let err = eval_encode_function(
            "encode",
            vec![
                StoredValue::Bytes(vec![0; MAX_STRING_OUTPUT_BYTES / 4 * 3 + 1]),
                StoredValue::Text("base64".to_owned()),
            ],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));

        let err = eval_encode_function(
            "encode",
            vec![
                StoredValue::Bytes(vec![0xff; MAX_STRING_OUTPUT_BYTES / 4 + 1]),
                StoredValue::Text("escape".to_owned()),
            ],
        )
        .unwrap_err();
        assert!(err.to_string().contains("requested length too large"));
    }

    #[test]
    fn decode_and_digest_keep_pg_error_messages() {
        assert_eq!(
            eval_decode_function(
                "decode",
                vec![
                    StoredValue::Text("***".to_owned()),
                    StoredValue::Text("base64".to_owned()),
                ],
            )
            .unwrap_err()
            .to_string(),
            "invalid symbol \"*\" found while decoding base64 sequence"
        );
        assert_eq!(
            eval_decode_function(
                "decode",
                vec![
                    StoredValue::Text("616263".to_owned()),
                    StoredValue::Text(" hex ".to_owned()),
                ],
            )
            .unwrap_err()
            .to_string(),
            "unrecognized encoding: \" hex \""
        );
        assert_eq!(
            eval_digest_function(
                "digest",
                vec![
                    StoredValue::Text("hello".to_owned()),
                    StoredValue::Text(" sha256 ".to_owned()),
                ],
            )
            .unwrap_err()
            .to_string(),
            "Cannot use \" sha256 \": No such hash algorithm"
        );
    }

    #[test]
    fn decode_escape_matches_db9_local_lenient_semantics() {
        assert_eq!(bytea_decode_escape(r"\1").unwrap(), vec![1]);
        assert_eq!(bytea_decode_escape(r"\12").unwrap(), vec![0o12]);
        assert_eq!(bytea_decode_escape(r"\123").unwrap(), vec![0o123]);
        assert_eq!(bytea_decode_escape(r"\x").unwrap(), br"\x".to_vec());
        assert_eq!(bytea_decode_escape(r"\").unwrap(), br"\".to_vec());
        bytea_decode_escape(r"\8").unwrap_err();
        bytea_decode_escape(r"\999").unwrap_err();
    }
}

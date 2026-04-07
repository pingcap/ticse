use super::super::*;

pub(in super::super) fn bytea_encode_escape(bytes: &[u8]) -> String {
    if bytes.iter().all(|&b| b != 0x00 && b != b'\\' && b < 0x80) {
        return unsafe { String::from_utf8_unchecked(bytes.to_vec()) };
    }

    let mut out = Vec::with_capacity(bytes.len().saturating_mul(4));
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
    unsafe { String::from_utf8_unchecked(out) }
}

pub(in super::super) fn bytea_decode_escape(input: &str) -> Result<Vec<u8>> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0usize;
    while idx < bytes.len() {
        match bytes[idx] {
            b'\\' => {
                let next = bytes
                    .get(idx + 1)
                    .copied()
                    .ok_or_else(|| Error::Other("invalid DB9 escape bytea literal".to_owned()))?;
                if next == b'\\' {
                    out.push(b'\\');
                    idx += 2;
                    continue;
                }
                let octal = bytes
                    .get(idx + 1..idx + 4)
                    .ok_or_else(|| Error::Other("invalid DB9 escape bytea literal".to_owned()))?;
                if !octal.iter().all(|b| matches!(b, b'0'..=b'7')) {
                    return Err(Error::Other("invalid DB9 escape bytea literal".to_owned()));
                }
                let value = (octal[0] - b'0') << 6 | (octal[1] - b'0') << 3 | (octal[2] - b'0');
                out.push(value);
                idx += 4;
            }
            other => {
                out.push(other);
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
            StoredValue::Text(value) => value.into_bytes(),
            StoredValue::Bytes(value) => value,
            other => stored_value_to_string(&other)?.into_bytes(),
        };
        Ok(StoredValue::Bytes(Sha256::digest(bytes).to_vec()))
    })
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
        base64::encode(&data)
    } else if fmt.eq_ignore_ascii_case("hex") {
        hex::encode(&data)
    } else if fmt.eq_ignore_ascii_case("escape") {
        bytea_encode_escape(&data)
    } else {
        return Err(Error::Other(format!(
            "DB9 function '{}' received unrecognized encoding '{}'",
            function_name, fmt
        )));
    };
    Ok(StoredValue::Text(out))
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
        base64::decode(data.as_bytes()).map_err(|err| {
            Error::Other(format!(
                "DB9 function '{}' received invalid base64 data: {err}",
                function_name
            ))
        })?
    } else if fmt.eq_ignore_ascii_case("hex") {
        let trimmed = data.trim();
        let trimmed = trimmed.strip_prefix("\\x").unwrap_or(trimmed);
        hex::decode(trimmed).map_err(|err| {
            Error::Other(format!(
                "DB9 function '{}' received invalid hex data: {err}",
                function_name
            ))
        })?
    } else if fmt.eq_ignore_ascii_case("escape") {
        bytea_decode_escape(&data)?
    } else {
        return Err(Error::Other(format!(
            "DB9 function '{}' received unrecognized encoding '{}'",
            function_name, fmt
        )));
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
        StoredValue::Text(value) => value.trim().to_ascii_lowercase(),
        other => stored_value_to_string(&other)?.trim().to_ascii_lowercase(),
    };

    let digest = match algorithm.as_str() {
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
        other => {
            return Err(Error::Other(format!(
                "DB9 function '{}' received unsupported digest algorithm '{}'",
                function_name, other
            )));
        }
    };

    Ok(StoredValue::Bytes(digest))
}
